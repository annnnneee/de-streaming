import hashlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyiceberg.expressions import In
from app.common import BASE, CONFIG, catalog, save, now


def main():
    cat = catalog()
    silver = cat.load_table("silver.vacancies")
    bronze = cat.load_table("bronze.vacancies")
    rows = (
        silver.scan(selected_fields=("vacancy_id", "name", "published_at")).to_arrow().to_pylist()
    )
    descriptions = (
        bronze.scan(
            row_filter=In("vacancy_id", [str(r["vacancy_id"]) for r in rows]),
            selected_fields=("vacancy_id", "description"),
        )
        .to_arrow()
        .to_pylist()
    )
    descriptions = {int(r["vacancy_id"]): r["description"] for r in descriptions}
    assert len(descriptions) == len(rows)
    rows.sort(key=lambda r: (r["published_at"], r["vacancy_id"]), reverse=True)
    selected, seen = [], set()
    for row in rows:
        description = descriptions[row["vacancy_id"]]
        if description in seen:
            continue
        seen.add(description)
        selected.append({**row, "description": description})
    batch = selected[: CONFIG["sample_size"]]
    assert len(batch) >= 150
    save(BASE / "data/batch.json", batch)
    save(
        BASE / "evidence/selection.json",
        {
            "prepared_at": now(),
            "silver_snapshot": silver.current_snapshot().snapshot_id,
            "bronze_snapshot": bronze.current_snapshot().snapshot_id,
            "silver_count": len(rows),
            "unique_descriptions": len(selected),
            "selected": len(batch),
            "order": "published_at DESC, vacancy_id DESC; exact description dedup; limit",
            "description_source": "bronze.vacancies joined by vacancy_id to silver.vacancies",
            "ids": [r["vacancy_id"] for r in batch],
            "batch_sha256": hashlib.sha256((BASE / "data/batch.json").read_bytes()).hexdigest(),
            "rows": [
                {
                    "vacancy_id": r["vacancy_id"],
                    "published_at": r["published_at"],
                    "description_sha256": hashlib.sha256(r["description"].encode()).hexdigest(),
                }
                for r in batch
            ],
        },
    )
    print("Silver:", len(rows), "уникальных описаний:", len(selected), "отобрано:", len(batch))
    print("Порядок: дата убывает, ID убывает. Дубли точных описаний удалены до LIMIT")
    print("Описание восстановлено из Bronze по ID, таблицы ДЗ 6 не изменены")
    print("Максимальная длина описания:", max(len(r["description"]) for r in batch))


if __name__ == "__main__":
    main()
