"""Shared configuration, schemas and the actual SQLite catalog from HW6."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv
from jsonschema import Draft202012Validator, FormatChecker
from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
MODEL_URL = os.getenv("MODEL_URL", "http://127.0.0.1:8088")
MODEL_NAME = "Qwen2.5-1.5B-Instruct-Q4_K_M"
VACANCIES = "vacancies"
ANSWERS = "answers"
DECISION_GROUP = "hw7-decision"
SINK_GROUP = "hw7-iceberg-sink"
TABLE = "hw7.answers"
CATALOG_PATH = Path(os.getenv("ICEBERG_CATALOG_PATH",
    str(ROOT.parent / "data-engineering-hw6/catalog/catalog.db"))).resolve()
for folder in ("data", "results", "evidence", "run"):
    (ROOT / folder).mkdir(exist_ok=True)

def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")

def event(kind, **values):
    print(json.dumps({"event": kind, "at": utcnow(), **values},
                     ensure_ascii=False, default=str), flush=True)

def save(path, value):
    target = ROOT / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

def load_batch():
    return json.loads((ROOT / "data/selected-vacancies.json").read_text(encoding="utf-8"))

def catalog():
    return load_catalog("hw6", type="sql", uri=f"sqlite:///{CATALOG_PATH.as_posix()}",
        warehouse="s3://hw6-lakehouse/warehouse", **{
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": os.getenv("S3_ENDPOINT", "http://127.0.0.1:9000"),
        "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
        "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
        "s3.region": "us-east-1", "s3.force-virtual-addressing": "false"})

def validator(name):
    schema=json.loads((ROOT / f"schemas/{name}.json").read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())

def encode(payload):
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")