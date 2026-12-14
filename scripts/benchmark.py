import sys
import hashlib
import requests
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.common import BASE, CONFIG, load, save, now
from app.model import clean_text, infer


def main():
    rows = sorted(
        load(BASE / "data/batch.json"),
        key=lambda r: (-len(clean_text(r["description"])), -r["vacancy_id"]),
    )[:20]
    infer({"name": "Разработчик Python", "description": "Работа полностью удалённая"}, False, True)
    results = []
    for i, row in enumerate(rows):
        measurements = {}
        for mode in [False, True] if i % 2 == 0 else [True, False]:
            started = time.perf_counter()
            result = infer(row, mode, True)
            measurements["chunks" if mode else "whole"] = {
                **result,
                "wall_seconds": time.perf_counter() - started,
            }
        changed = measurements["whole"]["work_format"] != measurements["chunks"]["work_format"]
        results.append(
            {
                "vacancy_id": row["vacancy_id"],
                "name": row["name"],
                "chars": len(clean_text(row["description"])),
                **measurements,
                "changed": changed,
            }
        )
        save(BASE / "evidence/benchmark_rows.json", results)
        print(
            i + 1,
            row["vacancy_id"],
            measurements["whole"]["work_format"],
            "→",
            measurements["chunks"]["work_format"],
            "изменился:",
            changed,
            flush=True,
        )
    reference_path = BASE / "evidence/work_format_reference.json"
    quality = {}
    if reference_path.exists():
        reference = {r["vacancy_id"]: r["accepted"] for r in load(reference_path)["rows"]}
        for mode in ("whole", "chunks"):
            quality[mode] = sum(
                r[mode]["work_format"] in reference[r["vacancy_id"]] for r in results
            )
        print("Совпадение с контрольной разметкой:", quality, "из 20")
    whole = sum(r["whole"]["wall_seconds"] for r in results)
    divided = sum(r["chunks"]["wall_seconds"] for r in results)
    save(
        BASE / "evidence/benchmark.json",
        {
            "at": now(),
            "model": CONFIG["model"],
            "batch_sha256": hashlib.sha256((BASE / "data/batch.json").read_bytes()).hexdigest(),
            "chunk_chars": CONFIG["chunk_chars"],
            "backend_version": requests.get(
                CONFIG["backend_url"] + "/api/version", timeout=10
            ).json(),
            "model_inventory": requests.get(CONFIG["backend_url"] + "/api/tags", timeout=10).json(),
            "count": len(results),
            "changed": sum(r["changed"] for r in results),
            "whole_seconds": whole,
            "chunks_seconds": divided,
            "time_ratio": divided / whole,
            "selection": "20 longest cleaned descriptions within selected batch",
            "warmup_excluded": True,
            "alternating_order": True,
            "reference_matches": quality,
            "decision": None,
        },
    )
    print("20 длинных вакансий проверены. Изменений:", sum(r["changed"] for r in results))
    print(
        "Время целиком:",
        round(whole, 2),
        "по частям:",
        round(divided, 2),
        "отношение:",
        round(divided / whole, 2),
    )
    print("Перед потоком требуется записать решение о нарезке по результатам проверки")


if __name__ == "__main__":
    main()
