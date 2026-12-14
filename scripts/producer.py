import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from confluent_kafka import Producer
from app.common import BASE, CONFIG, directory, emit, load, now, save, state, validator


def main():
    st = state()
    marker = directory() / "producer.json"
    if marker.exists():
        raise RuntimeError("Отправка уже выполнена. Для нового опыта создайте новый запуск")
    producer = Producer(
        {
            "bootstrap.servers": CONFIG["bootstrap_servers"],
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    check = validator("vacancies")
    sent = []
    for row in load(BASE / "data/batch.json"):
        value = {key: row[key] for key in ("vacancy_id", "name", "description")}
        value["sent_at"] = now()
        check.validate(value)
        deliveries = []
        producer.produce(
            st["vacancies_topic"],
            key=str(row["vacancy_id"]),
            value=json.dumps(value, ensure_ascii=False).encode(),
            on_delivery=lambda error, message: deliveries.append((error, message.offset())),
        )
        assert producer.flush(30) == 0
        assert deliveries and deliveries[0][0] is None, deliveries
        sent.append(
            {
                "vacancy_id": row["vacancy_id"],
                "offset": deliveries[0][1],
                "sent_at": value["sent_at"],
            }
        )
        emit("sent", **sent[-1])
    save(marker, sent)
    emit("producer_complete", count=len(sent))


if __name__ == "__main__":
    main()
