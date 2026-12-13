import os
from pathlib import Path

import boto3
from botocore.config import Config
from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession


HW3_DIR = Path("..") / "HW3"
RAW_VACANCIES_PATH = HW3_DIR / "data" / "it_vacancies_2024.csv"
SKILL_ALIASES_PATH = HW3_DIR / "data" / "skills_alias.csv"
HW3_RESULTS_DIR = HW3_DIR / "results"

LOGS_DIR = Path("logs")
RESULTS_DIR = Path("results")
CATALOG_FILE = Path("catalog") / "catalog.db"

ENDPOINT_URL = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "antrall")
SECRET_KEY = os.environ.get("S3_SECRET_KEY", "antrall123")
REGION = "us-east-1"
BUCKET_NAME = "hh-lake"
WAREHOUSE_PREFIX = "warehouse"
WAREHOUSE_URL = f"s3://{BUCKET_NAME}/{WAREHOUSE_PREFIX}"

CATALOG_NAME = "lake"
BRONZE_VACANCIES = "lake.bronze.vacancies"
BRONZE_ALIASES = "lake.bronze.skill_aliases"
SILVER_VACANCIES = "lake.silver.vacancies"
GOLD_STACKS = "lake.gold.skill_stacks"

VARIANT_ROLE = "Программист, разработчик на C и C++"
RUB_PER_CURRENCY = {
    "RUR": 1,
    "USD": 90,
    "EUR": 100,
    "KZT": 0.19,
}
NET_SALARY_SHARE = 0.87
MIN_SALARY_RUB = 10_000
MAX_SALARY_RUB = 2_000_000

ICEBERG_PACKAGES = ",".join(
    [
        "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0",
        "org.apache.iceberg:iceberg-aws-bundle:1.10.0",
        "org.xerial:sqlite-jdbc:3.46.1.3",
    ]
)


def ensure_bucket():
    client = boto3.client(
        "s3",
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=REGION,
        config=Config(s3={"addressing_style": "path"}),
    )
    existing = {bucket["Name"] for bucket in client.list_buckets()["Buckets"]}
    if BUCKET_NAME not in existing:
        client.create_bucket(Bucket=BUCKET_NAME)

    return BUCKET_NAME in existing


def create_spark_session(application_name):
    CATALOG_FILE.parent.mkdir(exist_ok=True)
    prefix = f"spark.sql.catalog.{CATALOG_NAME}"

    spark = (
        SparkSession.builder.master("local[*]")
        .appName(application_name)
        .config("spark.jars.packages", ICEBERG_PACKAGES)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{prefix}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config(f"{prefix}.uri", f"jdbc:sqlite:{CATALOG_FILE.as_posix()}")
        .config(f"{prefix}.jdbc.schema-version", "V1")
        .config(f"{prefix}.warehouse", WAREHOUSE_URL)
        .config(f"{prefix}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{prefix}.s3.endpoint", ENDPOINT_URL)
        .config(f"{prefix}.s3.path-style-access", "true")
        .config(f"{prefix}.s3.access-key-id", ACCESS_KEY)
        .config(f"{prefix}.s3.secret-access-key", SECRET_KEY)
        .config(f"{prefix}.client.region", REGION)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    return spark


def load_catalog():
    return SqlCatalog(
        CATALOG_NAME,
        **{
            "uri": f"sqlite:///{CATALOG_FILE.as_posix()}",
            "warehouse": WAREHOUSE_URL,
            "s3.endpoint": ENDPOINT_URL,
            "s3.access-key-id": ACCESS_KEY,
            "s3.secret-access-key": SECRET_KEY,
            "s3.region": REGION,
            "s3.force-virtual-addressing": "false",
        },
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
