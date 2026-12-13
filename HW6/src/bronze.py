import DataEngineering.HW6.src.common as common


def read_csv(spark, path):
    return (
        spark.read
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("inferSchema", False)
        .csv(str(path))
    )


def write_bronze(log, spark, path, table_name):
    frame = read_csv(spark, path)
    frame.writeTo(table_name).using("iceberg").tableProperty("write.format.default", "parquet").createOrReplace()

    rows = spark.table(table_name).count()
    columns = spark.table(table_name).schema.fields
    all_strings = all(field.dataType.simpleString() == "string" for field in columns)
    size_mib = path.stat().st_size / 1024 / 1024
    log(f"{table_name}: source {path.as_posix()} ({size_mib:.0f} MiB)")
    log(f"{table_name}: {rows} rows, {len(columns)} columns, all columns are strings: {all_strings}")

    return rows


def main():
    log = common.StageLog("01_bronze")
    existed = common.ensure_bucket()
    log(f"bucket {common.BUCKET_NAME} at {common.ENDPOINT_URL}: {'exists' if existed else 'created'}")
    spark = common.create_spark_session("hw6-bronze")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

    write_bronze(log, spark, common.RAW_VACANCIES_PATH, common.BRONZE_VACANCIES)
    write_bronze(log, spark, common.SKILL_ALIASES_PATH, common.BRONZE_ALIASES)

    log("== data files of the bronze vacancies table")
    files = spark.sql(f"SELECT file_path, file_format, record_count, file_size_in_bytes FROM {common.BRONZE_VACANCIES}.files")
    rows = [
        (row.file_path.rsplit("/", 1)[-1], row.file_format, row.record_count, round(row.file_size_in_bytes / 1024 / 1024, 1))
        for row in files.collect()
    ]
    log.table(["file", "format", "records", "size, MiB"], rows)
    log(f"total: {len(rows)} files, {sum(row[2] for row in rows)} records")

    spark.stop()


if __name__ == "__main__":
    main()
