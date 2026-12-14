import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from confluent_kafka import Consumer, Producer, TopicPartition
from app.common import BASE, CONFIG, directory, emit, load, now, save, state, validator
from app.model import infer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--checkpoint", type=int)
    args = parser.parse_args()
    st = state()
    policy = load(BASE / "evidence/benchmark.json")["decision"]
    assert policy and isinstance(policy["use_chunks"], bool)
    consumer = Consumer(
        {
            "bootstrap.servers": CONFIG["bootstrap_servers"],
            "group.id": st["decision_group"],
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 900000,
            "isolation.level": "read_committed",
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": CONFIG["bootstrap_servers"],
            "transactional.id": st["run_id"] + "-decision",
            "transaction.timeout.ms": 60000,
        }
    )
    producer.init_transactions(60)
    consumer.subscribe([st["vacancies_topic"]])
    input_check, output_check = validator("vacancies"), validator("answers")
    first = True
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            value = json.loads(message.value())
            input_check.validate(value)
            if first:
                emit("first_offset", offset=message.offset(), vacancy_id=value["vacancy_id"])
                first = False
            result = infer(value, policy["use_chunks"])
            answer = {
                "vacancy_id": value["vacancy_id"],
                "grade": result["grade"],
                "work_format": result["work_format"],
                "model": CONFIG["model"],
                "answered_at": now(),
            }
            output_check.validate(answer)
            producer.begin_transaction()
            try:
                producer.produce(
                    st["answers_topic"],
                    key=str(value["vacancy_id"]),
                    value=json.dumps(answer, ensure_ascii=False).encode(),
                )
                producer.send_offsets_to_transaction(
                    [TopicPartition(message.topic(), message.partition(), message.offset() + 1)],
                    consumer.consumer_group_metadata(),
                    30,
                )
                producer.commit_transaction(30)
            except BaseException:
                producer.abort_transaction(30)
                raise
            progress = {
                "next_offset": message.offset() + 1,
                "vacancy_id": value["vacancy_id"],
                "at": now(),
            }
            save(directory() / "decision_progress.json", progress)
            with (directory() / "model_calls.jsonl").open("a") as stream:
                stream.write(
                    json.dumps({"vacancy_id": value["vacancy_id"], **result}, ensure_ascii=False)
                    + "\n"
                )
            emit(
                "answered",
                **answer,
                next_offset=message.offset() + 1,
                seconds=round(result["seconds"], 3),
            )
            if args.checkpoint and message.offset() + 1 == args.checkpoint:
                emit("checkpoint_ready", next_offset=message.offset() + 1)
                while True:
                    time.sleep(1)
            if message.offset() + 1 >= st["count"]:
                return
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
