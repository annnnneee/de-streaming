import datetime as dt
import json
import os
from pathlib import Path

import pyarrow as pa
from jsonschema import Draft202012Validator, FormatChecker
from pyiceberg.catalog import load_catalog

os.environ.setdefault("PYICEBERG_MAX_WORKERS", "2")

BASE = Path(__file__).resolve().parents[1]
CONFIG = json.loads((BASE / "config.json").read_text())


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def load(path):
    return json.loads(Path(path).read_text())


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")
    temporary.replace(path)


def state():
    return load(BASE / "data/state.json")


def directory():
    return BASE / "results" / state()["run_id"]


def emit(event, **values):
    print(
        json.dumps({"at": now(), "event": event, **values}, ensure_ascii=False, default=str),
        flush=True,
    )


def catalog():
    root = (BASE / CONFIG["lakehouse"]).resolve()
    original = load(root / "data/state.json")
    credentials = dict(
        line.split("=", 1)
        for line in (root / ".env").read_text().splitlines()
        if line and not line.startswith("#")
    )
    return load_catalog(
        "lakehouse",
        **{
            "type": "sql",
            "uri": "sqlite:///" + str(root / "data" / original["catalog_file"]),
            "warehouse": original["warehouse"],
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": credentials["S3_ENDPOINT"],
            "s3.access-key-id": credentials["S3_ACCESS_KEY"],
            "s3.secret-access-key": credentials["S3_SECRET_KEY"],
            "s3.region": "us-east-1",
            "s3.connect-timeout": "30",
            "s3.request-timeout": "180",
            "s3.force-virtual-addressing": "false",
        },
    )


def answer_schema():
    return pa.schema(
        [
            ("vacancy_id", pa.int64()),
            ("grade", pa.string()),
            ("work_format", pa.string()),
            ("model", pa.string()),
            ("answered_at", pa.string()),
        ]
    )


def validator(name):
    return Draft202012Validator(
        load(BASE / "schemas" / (name + ".json")), format_checker=FormatChecker()
    )
