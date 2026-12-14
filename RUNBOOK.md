# Порядок выполнения

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
ollama pull laya:322m-multilingual-bf16
```

Сервер модели запускается в отдельном терминале и остаётся работающим:

```bash
ollama serve
```

Подготовка и эксперимент:

```bash
python scripts/lab.py setup --new-run
python scripts/lab.py prepare
python scripts/lab.py benchmark
```

После проверки ответов на 20 длинных вакансиях нужно выбрать режим и записать реальное обоснование:

```bash
python scripts/lab.py decide --chunks yes --reason "Обоснование по результатам эксперимента"
```

`yes` включает нарезку, `no` оставляет целый текст.

```bash
python scripts/lab.py run
python scripts/lab.py verify
```

После 75-го ответа сервис принудительно останавливается на две минуты и продолжает с сохранённого offset.

Сохраняются скорость и лаг. Проверка сверяет Kafka с Iceberg и проверяет пропуски и дубли.

Итоговый `answers.csv` выгружается из Iceberg. Сохрани его для следующего ДЗ.
