import argparse
import hashlib
import datetime as dt
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from app.common import BASE, CONFIG, answer_schema, catalog, directory, load, now, save, state


def command(args):
    print("$", " ".join(args), flush=True)
    subprocess.run(args, cwd=BASE, check=True)


def setup(args):
    command(["docker", "compose", "up", "-d", "--wait", "--wait-timeout", "180"])
    admin = AdminClient({"bootstrap.servers": CONFIG["bootstrap_servers"]})
    run = dt.datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
    if (BASE / "data/state.json").exists() and not args.new_run:
        raise RuntimeError("Запуск уже создан. Новый: setup --new-run")
    st = {
        "run_id": run,
        "vacancies_topic": "vacancies-" + run,
        "answers_topic": "answers-" + run,
        "decision_group": "decision-" + run,
        "sink_group": "sink-" + run,
        "table": "streaming.answers_" + run.replace("-", "_"),
        "count": CONFIG["sample_size"],
        "model": CONFIG["model"],
        "created_at": now(),
    }
    for result in admin.create_topics(
        [
            NewTopic(st[key], num_partitions=1, replication_factor=1)
            for key in ("vacancies_topic", "answers_topic")
        ]
    ).values():
        result.result(30)
    cat = catalog()
    cat.create_namespace_if_not_exists("streaming")
    table = cat.create_table(
        st["table"],
        schema=answer_schema(),
        properties={"format-version": "2", "write.format.default": "parquet"},
    )
    save(BASE / "data/state.json", st)
    save(
        directory() / "setup.json",
        {**st, "table_location": table.location(), "catalog": "same SQLite catalog as HW6"},
    )
    print("Kafka: два топика, одна партиция в каждом")
    print("Каталог: SQLite из ДЗ 6. Таблица:", st["table"])
    print("Запуск:", run)


def prepare(args):
    command([sys.executable, "scripts/prepare.py"])


def benchmark(args):
    command([sys.executable, "scripts/benchmark.py"])


def decide(args):
    result = load(BASE / "evidence/benchmark.json")
    assert result["count"] == 20
    assert args.reason, "Нужно обоснование --reason"
    result["decision"] = {"use_chunks": args.chunks == "yes", "reason": args.reason, "at": now()}
    save(BASE / "evidence/benchmark.json", result)
    print("Нарезка:", result["decision"])


def group_status(label):
    st = state()
    args = [
        "docker",
        "compose",
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "localhost:9092",
        "--describe",
        "--group",
        st["decision_group"],
    ]
    result = subprocess.run(args, cwd=BASE, capture_output=True, text=True, timeout=30)
    output = result.stdout + result.stderr
    (directory() / ("kafka-group-" + label + ".txt")).write_text(output)
    print(output, flush=True)
    assert result.returncode == 0


def run(args):
    st = state()
    assert not (directory() / "producer.json").exists(), "Этот запуск уже отправлял данные"
    batch = load(BASE / "data/batch.json")
    benchmark = load(BASE / "evidence/benchmark.json")
    assert benchmark["decision"] is not None, "Сначала решение о нарезке"
    assert len(batch) == st["count"]
    assert benchmark["model"] == CONFIG["model"] == st["model"], (
        "Модель изменилась: повторите benchmark и setup"
    )
    assert (
        benchmark["batch_sha256"]
        == hashlib.sha256((BASE / "data/batch.json").read_bytes()).hexdigest()
    ), "Выборка изменилась"
    save(directory() / "selection.json", load(BASE / "evidence/selection.json"))
    save(directory() / "source_batch.json", batch)
    save(directory() / "benchmark.json", benchmark)
    save(directory() / "benchmark_rows.json", load(BASE / "evidence/benchmark_rows.json"))
    processes, handles = [], []

    def start(script, suffix="", extra=()):
        handle = (directory() / (script + suffix + ".jsonl")).open("w")
        handles.append(handle)
        process = subprocess.Popen(
            [sys.executable, "-u", "scripts/" + script + ".py", *extra],
            cwd=BASE,
            stdout=handle,
            stderr=subprocess.STDOUT,
        )
        processes.append(process)
        return process

    observer = Consumer(
        {
            "bootstrap.servers": CONFIG["bootstrap_servers"],
            "group.id": st["decision_group"],
            "enable.auto.commit": False,
        }
    )
    partition = TopicPartition(st["vacancies_topic"], 0)

    def metric():
        low, high = observer.get_watermark_offsets(partition, timeout=10, cached=False)
        committed = max(0, observer.committed([partition], timeout=10)[0].offset)
        rows = sum(
            t.file.record_count for t in catalog().load_table(st["table"]).scan().plan_files()
        )
        record = {
            "at": now(),
            "elapsed_seconds": time.monotonic() - started,
            "topic_end": high,
            "committed_offset": committed,
            "group_lag": high - committed,
            "iceberg_rows": rows,
            "pipeline_lag": high - rows,
        }
        with (directory() / "metrics.jsonl").open("a") as f:
            f.write(json.dumps(record) + "\n")
        print(
            f"Iceberg {rows}/{st['count']}, offset {committed}, LAG {record['group_lag']}, до Iceberg {record['pipeline_lag']}",
            flush=True,
        )
        return record

    started = time.monotonic()
    try:
        sink = start("consumer")
        decision = start("decision", "-before", ("--checkpoint", str(CONFIG["stop_after"])))
        producer = start("producer")
        killed_at = None
        restarted = False
        before = None
        first_kill_wall = None
        last_measure = 0
        while time.monotonic() - started < 7200:
            for process in (producer, sink):
                if process.poll() not in (None, 0):
                    raise RuntimeError(f"Сервис завершился с кодом {process.returncode}")
            if decision.poll() not in (None, 0) and (killed_at is None or restarted):
                raise RuntimeError("Сервис модели завершился до теста остановки")
            progress_file = directory() / "decision_progress.json"
            if (
                killed_at is None
                and progress_file.exists()
                and load(progress_file)["next_offset"] >= CONFIG["stop_after"]
            ):
                decision.kill()
                decision.wait(10)
                killed_at = time.monotonic()
                first_kill_wall = now()
                before = metric()
                assert before["committed_offset"] == CONFIG["stop_after"]
                print(
                    "Сервис модели принудительно остановлен: SIGKILL, offset",
                    before["committed_offset"],
                    flush=True,
                )
                group_status("stopped")
            if (
                killed_at is not None
                and not restarted
                and time.monotonic() - killed_at >= CONFIG["pause_seconds"]
            ):
                during = metric()
                assert during["committed_offset"] == before["committed_offset"]
                group_status("paused")
                downtime = time.monotonic() - killed_at
                decision = start("decision", "-after")
                restarted = True
                save(
                    directory() / "restart.json",
                    {
                        "signal": "SIGKILL",
                        "killed_at": first_kill_wall,
                        "restarted_at": now(),
                        "pause_seconds": downtime,
                        "committed_before": before["committed_offset"],
                        "committed_during_pause": during["committed_offset"],
                        "checkpoint": "After committed message 75, before reading next vacancy",
                    },
                )
                print(
                    "Сервис перезапущен с той же группой, пауза:",
                    round(downtime, 2),
                    "с",
                    flush=True,
                )
            if time.monotonic() - last_measure >= CONFIG["poll_interval_seconds"]:
                measurement = metric()
                last_measure = time.monotonic()
                if measurement["iceberg_rows"] == st["count"]:
                    assert restarted
                    assert measurement["group_lag"] == 0
                    break
            time.sleep(0.25)
        else:
            raise TimeoutError("Поток не завершился за 2 часа")
        for process in (producer, sink, decision):
            assert process.wait(60) == 0
        elapsed = time.monotonic() - started
        restart = load(directory() / "restart.json")
        group_status("complete")
        active = elapsed - restart["pause_seconds"]
        summary = {
            "count": st["count"],
            "elapsed_seconds": elapsed,
            "pause_seconds": restart["pause_seconds"],
            "active_seconds": active,
            "vacancies_per_minute_including_pause": st["count"] * 60 / elapsed,
            "vacancies_per_minute_excluding_pause": st["count"] * 60 / active,
            "final_group_lag": measurement["group_lag"],
            "final_pipeline_lag": measurement["pipeline_lag"],
        }
        save(directory() / "metrics.json", summary)
        print(
            "Скорость с паузой:",
            round(summary["vacancies_per_minute_including_pause"], 2),
            "вакансий/мин",
        )
        print(
            "Скорость без паузы:",
            round(summary["vacancies_per_minute_excluding_pause"], 2),
            "вакансий/мин",
        )
    finally:
        observer.close()
        for process in processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        for handle in handles:
            handle.close()


def verify(args):
    command([sys.executable, "scripts/verify.py"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage", choices=["setup", "prepare", "benchmark", "decide", "run", "verify"]
    )
    parser.add_argument("--new-run", action="store_true")
    parser.add_argument("--chunks", choices=["yes", "no"])
    parser.add_argument("--reason")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        globals()[args.stage](args)
        return
    log = BASE / "logs" / (dt.datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + args.stage + ".txt")
    log.parent.mkdir(exist_ok=True)
    with log.open("w") as stream:
        process = subprocess.Popen(
            [sys.executable, "-u", __file__, *sys.argv[1:], "--worker"],
            cwd=BASE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        for line in process.stdout:
            print(line, end="", flush=True)
            stream.write(line)
            stream.flush()
        code = process.wait()
        stream.write(f"Код завершения: {code}\n")
    print("Код завершения:", code, "Журнал:", log.relative_to(BASE))
    if code == 0 and (BASE / "data/state.json").exists():
        path = directory() / "logs.json"
        manifest = load(path) if path.exists() else {}
        manifest[args.stage] = str(log.relative_to(BASE))
        save(path, manifest)
    sys.exit(code)


if __name__ == "__main__":
    main()
