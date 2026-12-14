import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.model import chunks, clean_text, infer
from app.common import validator
from jsonschema import ValidationError


class PipelineTests(unittest.TestCase):
    def test_chunks_preserve_words(self):
        text = " ".join("слово" + str(i) for i in range(900))
        parts = chunks(text, 300)
        self.assertEqual(" ".join(parts), text)
        self.assertTrue(all(len(p) <= 300 for p in parts))

    def test_html(self):
        self.assertEqual(clean_text("<p>Удалённо &amp; гибрид</p>"), "Удалённо & гибрид")

    def test_tail_format_survives(self):
        probabilities = {"junior": 0.1, "middle": 0.6, "senior": 0.2, "lead": 0.1}

        def answer(name, text, only_format):
            value = "удалённо" if "удалённо" in text else "не указано"
            return {
                "seconds": 1,
                "answers": {
                    "work_format": {"choice": value},
                    "grade": {"probabilities": probabilities},
                },
            }

        with patch("app.model.ask", side_effect=answer):
            result = infer(
                {"name": "Python", "description": "Разработка " * 500 + "Работа удалённо"}, True
            )
        self.assertEqual(result["work_format"], "удалённо")
        self.assertEqual(result["grade"], "middle")
        self.assertGreater(len(result["parts"]), 1)

    def test_schema_rejects_bad_grade_and_extra_field(self):
        row = {
            "vacancy_id": 1,
            "grade": "middle",
            "work_format": "офис",
            "model": "test",
            "answered_at": "2026-12-14T10:00:00+03:00",
        }
        check = validator("answers")
        check.validate(row)
        with self.assertRaises(ValidationError):
            check.validate({**row, "grade": "unknown"})
        with self.assertRaises(ValidationError):
            check.validate({**row, "extra": True})


if __name__ == "__main__":
    unittest.main()
