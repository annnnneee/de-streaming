import re
import time
from html import unescape

import requests
from app.common import CONFIG

QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": "Определи грейд вакансии по названию и требованиям. Выбери наиболее подходящий из четырёх вариантов",
        "criteria": {
            "junior": "Junior, стажёр, начинающий, небольшой опыт, обучение под руководством",
            "middle": "Middle, самостоятельный разработчик, опыт обычно 2–4 года",
            "senior": "Senior, старший разработчик, большой опыт, сложные технические решения",
            "lead": "Lead, тимлид, руководитель команды, управление людьми и разработкой",
        },
    },
    "work_format": {
        "type": "choice",
        "instructions": "Какой формат работы предлагается кандидату? Не учитывай рассказ о клиентах или других сотрудниках. Удалённая работа с обязательным посещением офиса — гибрид",
        "criteria": {
            "офис": "Работа в офисе, удалённая работа не предлагается",
            "гибрид": "Сочетание работы из дома и обязательного посещения офиса",
            "удалённо": "Полностью удалённая работа или возможность выбрать полностью удалённый формат",
            "не указано": "В тексте нет условий о месте работы кандидата",
        },
    },
}


def clean_text(value):
    return re.sub(r"\s+", " ", unescape(re.sub(r"<[^>]+>", " ", value))).strip()


def chunks(text, size=None):
    size = size or CONFIG["chunk_chars"]
    output = []
    while text:
        end = min(len(text), size)
        if end < len(text):
            boundary = text.rfind(" ", size // 2, end)
            if boundary > 0:
                end = boundary
        output.append(text[:end])
        text = text[end:].lstrip()
    return output or [""]


def ask(name, description, only_format=False):
    questions = {"work_format": QUESTIONS["work_format"]} if only_format else QUESTIONS
    body = {
        "model": CONFIG["model"],
        "state": name + "\n" + description,
        "questions": questions,
        "keep_alive": "30m",
    }
    started = time.perf_counter()
    response = requests.post(CONFIG["backend_url"] + "/v1/systemone", json=body, timeout=180)
    response.raise_for_status()
    raw = response.json()
    for key in questions:
        if raw["answers"][key]["choice"] not in questions[key]["criteria"]:
            raise ValueError(f"Некорректный ответ модели: {key}")
    return {
        "answers": raw["answers"],
        "seconds": time.perf_counter() - started,
        "usage": raw.get("usage", {}),
        "model": raw.get("model"),
    }


def infer(row, use_chunks, only_format=False):
    text = clean_text(row["description"])
    parts = chunks(text) if use_chunks else [text]
    answers = [ask(row["name"], part, only_format) for part in parts]
    formats = [a["answers"]["work_format"]["choice"] for a in answers]
    work_format = next(
        (value for value in ("гибрид", "удалённо", "офис") if value in formats), "не указано"
    )
    result = {
        "work_format": work_format,
        "seconds": sum(a["seconds"] for a in answers),
        "parts": answers,
    }
    if not only_format:
        scores = {
            grade: sum(a["answers"]["grade"]["probabilities"][grade] for a in answers)
            / len(answers)
            for grade in QUESTIONS["grade"]["criteria"]
        }
        result["grade"] = max(scores, key=scores.get)
        result["grade_probabilities"] = scores
    return result
