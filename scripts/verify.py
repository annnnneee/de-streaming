import csv
import hashlib
import json
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from confluent_kafka import Consumer, KafkaError, TopicPartition
from app.common import BASE, CONFIG, catalog, directory, load, save, state, validator
from app.model import clean_text


def main():
    st = state()
    root = directory()
    cat = catalog()
    table = cat.load_table(st["table"])
    rows = sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["vacancy_id"])
    batch = load(BASE / "data/batch.json")
    expected = {r["vacancy_id"] for r in batch}
    ids = [r["vacancy_id"] for r in rows]
    bench = load(root / "benchmark.json")
    details = load(root / "benchmark_rows.json")
    restart = load(root / "restart.json")
    metrics = load(root / "metrics.json")
    selection = load(root / "selection.json")
    checks = {
        "at_least_150": len(batch) >= 150,
        "selected_from_silver": expected
        <= {
            r["vacancy_id"]
            for r in cat.load_table("silver.vacancies")
            .scan(selected_fields=("vacancy_id",))
            .to_arrow()
            .to_pylist()
        },
        "batch_unchanged": hashlib.sha256((BASE / "data/batch.json").read_bytes()).hexdigest()
        == selection["batch_sha256"],
        "ordered_descending": batch
        == sorted(batch, key=lambda r: (r["published_at"], r["vacancy_id"]), reverse=True),
        "unique_descriptions": len({r["description"] for r in batch}) == len(batch),
        "same_catalog": cat.table_exists("silver.vacancies")
        and cat.table_exists("gold.skills")
        and cat.table_exists(st["table"]),
        "no_losses": set(ids) == expected,
        "no_duplicates": len(ids) == len(set(ids)) == len(batch),
        "same_schema": table.schema().column_names
        == list(load(BASE / "schemas/answers.json")["properties"]),
        "benchmark_20_longest": [r["vacancy_id"] for r in details]
        == [
            r["vacancy_id"]
            for r in sorted(
                batch, key=lambda r: (-len(clean_text(r["description"])), -r["vacancy_id"])
            )[:20]
        ],
        "benchmark_metrics": bench["count"] == 20
        and bench["changed"] == sum(r["changed"] for r in details)
        and bench["time_ratio"] > 0,
        "chunk_decision": bool(bench["decision"]["reason"]),
        "forced_stop": restart["signal"] == "SIGKILL" and restart["pause_seconds"] >= 120,
        "offset_preserved": restart["committed_before"]
        == restart["committed_during_pause"]
        == CONFIG["stop_after"],
        "metrics": metrics["final_group_lag"] == metrics["final_pipeline_lag"] == 0
        and metrics["vacancies_per_minute_including_pause"] > 0,
    }
    events = []
    for line in (root / "decision-after.jsonl").read_text().splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    first = next(e for e in events if e["event"] == "first_offset")
    checks["resumed_from_offset"] = first["offset"] == restart["committed_before"]
    check = validator("answers")
    for row in rows:
        check.validate(row)
    checks["answer_values"] = True
    consumer = Consumer(
        {
            "bootstrap.servers": CONFIG["bootstrap_servers"],
            "group.id": "audit-" + st["run_id"],
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "enable.partition.eof": True,
        }
    )
    consumer.assign([TopicPartition(st["answers_topic"], 0, 0)])
    messages = []
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    break
                raise RuntimeError(message.error())
            value = json.loads(message.value())
            check.validate(value)
            messages.append(value)
        else:
            raise TimeoutError("Не удалось дочитать топик ответов")
    finally:
        consumer.close()
    checks["kafka_matches_iceberg"] = sorted(messages, key=lambda r: r["vacancy_id"]) == rows
    save(root / "answers.json", rows)
    with (root / "answers.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=table.schema().column_names)
        writer.writeheader()
        writer.writerows(rows)
    save(
        root / "iceberg_metadata.json",
        {
            "table": st["table"],
            "metadata_location": table.metadata_location,
            "schema": table.schema().model_dump(),
            "snapshot_id": table.current_snapshot().snapshot_id,
            "files": table.inspect.files().to_pylist(),
        },
    )
    result = {
        "run_id": st["run_id"],
        "checks": checks,
        "all_passed": all(checks.values()),
        "count": len(rows),
        "grades": dict(Counter(r["grade"] for r in rows)),
        "work_formats": dict(Counter(r["work_format"] for r in rows)),
    }
    save(BASE / "evidence/verification.json", result)
    for name, passed in checks.items():
        print(name + ":", "OK" if passed else "FAIL")
    assert result["all_passed"]
    print("Все проверки пройдены. В Iceberg", len(rows), "ответов без потерь и дублей")
    print("Выгрузка:", root.relative_to(BASE) / "answers.csv")


if __name__ == "__main__":
    main()
