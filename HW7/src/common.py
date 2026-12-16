import json
import os
import subprocess
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog


LOGS_DIR = Path("logs")
RESULTS_DIR = Path("results")
SCHEMAS_DIR = Path("schemas")
SOURCE_BATCH_FILE = RESULTS_DIR / "source_batch.csv"
METRICS_FILE = RESULTS_DIR / "metrics.csv"

HW6_CATALOG_FILE = Path("..") / "HW6" / "catalog" / "catalog.db"
ENDPOINT_URL = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "antrall")
SECRET_KEY = os.environ.get("S3_SECRET_KEY", "antrall123")
REGION = "us-east-1"
WAREHOUSE_URL = "s3://hh-lake/warehouse"
CATALOG_NAME = "lake"
SILVER_VACANCIES = "silver.vacancies"
BRONZE_VACANCIES = "bronze.vacancies"
ANSWERS_NAMESPACE = "stream"
ANSWERS_TABLE = "stream.vacancy_answers"

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_CONTAINER = "kafka"
VACANCIES_TOPIC = "vacancies"
ANSWERS_TOPIC = "answers"
DECISION_GROUP = "decision-service"
SINK_GROUP = "iceberg-sink"

BATCH_SIZE = 150
PAUSE_SECONDS = 1.5

PYTHON_TYPES = {
    "integer": int,
    "string": str,
}


def load_catalog():
    return SqlCatalog(
        CATALOG_NAME,
        **{
            "uri": f"sqlite:///{HW6_CATALOG_FILE.as_posix()}",
            "warehouse": WAREHOUSE_URL,
            "s3.endpoint": ENDPOINT_URL,
            "s3.access-key-id": ACCESS_KEY,
            "s3.secret-access-key": SECRET_KEY,
            "s3.region": REGION,
            "s3.force-virtual-addressing": "false",
        },
    )


def load_schema(name):
    return json.loads((SCHEMAS_DIR / f"{name}.schema.json").read_text(encoding="utf-8"))


def validate(message, schema):
    for field in schema["required"]:
        if field not in message:
            raise ValueError(f"field {field} is missing")

    for field, value in message.items():
        if field not in schema["properties"]:
            raise ValueError(f"unexpected field {field}")
        rule = schema["properties"][field]
        if not isinstance(value, PYTHON_TYPES[rule["type"]]):
            raise ValueError(f"field {field} must be {rule['type']}")
        if "enum" in rule and value not in rule["enum"]:
            raise ValueError(f"field {field} has an unknown value {value}")


def kafka_command(script, *arguments):
    command = [
        "docker",
        "exec",
        KAFKA_CONTAINER,
        f"/opt/kafka/bin/{script}",
        "--bootstrap-server",
        "localhost:9092",
        *arguments,
    ]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")

    return result.stdout


def describe_group(group):
    output = kafka_command("kafka-consumer-groups.sh", "--describe", "--group", group)
    rows = []
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == group:
            rows.append((parts[1], int(parts[2]), parts[3], parts[4], parts[5]))

    return rows


class StageLog:
    def __init__(self, name):
        LOGS_DIR.mkdir(exist_ok=True)
        self.file = open(LOGS_DIR / f"{name}.txt", "w", encoding="utf-8")

    def __call__(self, message=""):
        for line in str(message).split("\n"):
            print(line, flush=True)
            self.file.write(line + "\n")
        self.file.flush()

    def table(self, headers, rows):
        self(format_table(headers, rows))

    def group(self, group):
        self(f"> kafka-consumer-groups.sh --describe --group {group}")
        self.table(
            ["topic", "partition", "current offset", "log end offset", "lag"],
            describe_group(group),
        )


def format_table(headers, rows):
    text_rows = [[format_value(value) for value in row] for row in rows]
    widths = [
        max(len(str(header)), *(len(row[index]) for row in text_rows)) if text_rows else len(str(header))
        for index, header in enumerate(headers)
    ]
    lines = ["  ".join(str(header).ljust(width) for header, width in zip(headers, widths))]
    lines.append("  ".join("-" * width for width in widths))
    for row in text_rows:
        lines.append("  ".join(value.ljust(width) for value, width in zip(row, widths)))

    return "\n".join(lines)


def format_value(value):
    if value is None:
        return "NULL"
    if isinstance(value, float):
        return f"{value:.1f}"

    return str(value)
