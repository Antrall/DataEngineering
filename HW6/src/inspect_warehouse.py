import sqlite3
from collections import defaultdict

import boto3
from botocore.config import Config

import DataEngineering.HW6.src.common as common


def create_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=common.ENDPOINT_URL,
        aws_access_key_id=common.ACCESS_KEY,
        aws_secret_access_key=common.SECRET_KEY,
        region_name=common.REGION,
        config=Config(s3={"addressing_style": "path"}),
    )


def list_warehouse_objects(client):
    paginator = client.get_paginator("list_objects_v2")
    objects = []
    for page in paginator.paginate(Bucket=common.BUCKET_NAME, Prefix=f"{common.WAREHOUSE_PREFIX}/"):
        objects.extend(page.get("Contents", []))

    return objects


def summarize_objects(objects):
    summary = defaultdict(lambda: {"data": 0, "metadata": 0, "bytes": 0})
    for item in objects:
        parts = item["Key"].split("/")
        table = f"{parts[1]}.{parts[2]}"
        kind = "data" if "/data/" in item["Key"] else "metadata"
        summary[table][kind] += 1
        summary[table]["bytes"] += item["Size"]

    return summary


def describe_partitioning(table):
    fields = table.spec().fields
    if not fields:
        return "unpartitioned"

    return ", ".join(f"{field.transform}({table.schema().find_column_name(field.source_id)})" for field in fields)


def main():
    log = common.StageLog("06_warehouse")
    catalog = common.load_catalog()

    log(f"catalog: SQLite file {common.CATALOG_FILE.as_posix()} ({common.CATALOG_FILE.stat().st_size // 1024} KiB)")
    with sqlite3.connect(common.CATALOG_FILE) as connection:
        rows = connection.execute(
            "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables ORDER BY table_namespace, table_name"
        ).fetchall()
    log.table(
        ["namespace", "table", "current metadata file"],
        [(namespace, name, location.rsplit("/", 1)[-1]) for namespace, name, location in rows],
    )

    log(f"== tables through PyIceberg (warehouse {common.WAREHOUSE_URL})")
    table_rows = []
    for namespace in sorted(namespace[0] for namespace in catalog.list_namespaces()):
        for _, name in catalog.list_tables(namespace):
            table = catalog.load_table(f"{namespace}.{name}")
            snapshot = table.current_snapshot()
            table_rows.append(
                (
                    f"{namespace}.{name}",
                    len(table.schema().fields),
                    snapshot.summary.additional_properties.get("total-records"),
                    len(table.snapshots()),
                    describe_partitioning(table),
                )
            )
    log.table(["table", "columns", "records", "snapshots", "partitioning"], table_rows)

    log("== objects of the warehouse in S3 (RustFS)")
    client = create_s3_client()
    objects = list_warehouse_objects(client)
    summary = summarize_objects(objects)
    log.table(
        ["table", "data files", "metadata files", "size, MiB"],
        [
            (table, values["data"], values["metadata"], round(values["bytes"] / 1024 / 1024, 1))
            for table, values in sorted(summary.items())
        ],
    )
    log(f"total: {len(objects)} objects, {sum(item['Size'] for item in objects) / 1024 / 1024:.1f} MiB")

    log("== some objects of the gold table")
    gold_objects = [item for item in objects if f"/{common.GOLD_STACKS.split('.')[-2]}/" in item["Key"]]
    for item in sorted(gold_objects, key=lambda entry: entry["Key"])[:6]:
        log(f"s3://{common.BUCKET_NAME}/{item['Key']}  {item['Size']} bytes")


if __name__ == "__main__":
    main()
