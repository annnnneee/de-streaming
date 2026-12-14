import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pyarrow as pa
from confluent_kafka import Consumer
from app.common import CONFIG, answer_schema, catalog, directory, emit, now, save, state, validator


def main():
    st = state()
    table = catalog().load_table(st["table"])
    existing = {r["vacancy_id"]: r for r in table.scan().to_arrow().to_pylist()}
    check = validator("answers")
    consumer = Consumer(
        {
            "bootstrap.servers": CONFIG["bootstrap_servers"],
            "group.id": st["sink_group"],
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
    )
    consumer.subscribe([st["answers_topic"]])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            row = json.loads(message.value())
            check.validate(row)
            if row["vacancy_id"] in existing:
                assert existing[row["vacancy_id"]] == row, "Повтор с другим содержимым"
                emit("duplicate_skipped", vacancy_id=row["vacancy_id"])
            else:
                table.append(pa.Table.from_pylist([row], schema=answer_schema()))
                existing[row["vacancy_id"]] = row
                emit(
                    "iceberg_commit",
                    vacancy_id=row["vacancy_id"],
                    rows=len(existing),
                    offset=message.offset(),
                )
            consumer.commit(message=message, asynchronous=False)
            save(
                directory() / "sink_progress.json",
                {"rows": len(existing), "at": now(), "last_offset": message.offset()},
            )
            if len(existing) == st["count"]:
                return
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
