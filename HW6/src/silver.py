import csv

import pyspark.sql.functions as functions
from pyspark.sql.functions import partitioning

import DataEngineering.HW6.src.common as common
import DataEngineering.HW6.src.quality as quality


PUBLISHED_AT_FORMAT = "yyyy-MM-dd'T'HH:mm:ssZ"
SILVER_COLUMNS = [
    "vacancy_id",
    "status",
    "snapshot_date",
    "published_at",
    "area",
    "employer_id",
    "employer_name",
    "name",
    "role",
    "sphere",
    "salary_from",
    "salary_to",
    "currency",
    "gross",
    "salary_rub",
    "salary_valid",
    "experience",
    "schedule",
    "employment",
    "skills",
]


def rub_per_currency_expression():
    expression = functions.when(functions.lit(False), functions.lit(None))
    for currency, rate in common.RUB_PER_CURRENCY.items():
        expression = expression.when(functions.col("currency") == currency, functions.lit(rate))

    return expression


def normalized_skills(spark, vacancies):
    aliases = spark.table(common.BRONZE_ALIASES)

    raw_skills = (
        vacancies
        .select(
            "vacancy_id",
            functions.explode(functions.split("key_skills", ",")).alias("raw_skill"),
        )
        .withColumn("raw_skill", functions.lower(functions.trim("raw_skill")))
        .filter(functions.col("raw_skill") != "")
    )

    return (
        raw_skills
        .join(aliases, raw_skills["raw_skill"] == aliases["alias"], "left")
        .select(
            raw_skills["vacancy_id"],
            functions.coalesce(aliases["skill"], raw_skills["raw_skill"]).alias("skill"),
        )
        .distinct()
        .groupBy("vacancy_id")
        .agg(functions.array_sort(functions.collect_set("skill")).alias("skills"))
    )


def typed_vacancies(spark):
    bronze = spark.table(common.BRONZE_VACANCIES).filter(functions.col("role") == common.VARIANT_ROLE)
    skills = normalized_skills(spark, bronze)

    typed = (
        bronze
        .join(skills, "vacancy_id", "left")
        .select(
            functions.col("vacancy_id").alias("raw_vacancy_id"),
            functions.col("published_at").alias("raw_published_at"),
            functions.col("salary_from").alias("raw_salary_from"),
            functions.col("salary_to").alias("raw_salary_to"),
            functions.col("vacancy_id").cast("long").alias("vacancy_id"),
            "status",
            functions.to_date("snapshot_date").alias("snapshot_date"),
            functions.to_timestamp("published_at", PUBLISHED_AT_FORMAT).alias("published_at"),
            "area",
            functions.col("employer_id").cast("long").alias("employer_id"),
            "employer_name",
            "name",
            "role",
            "sphere",
            functions.col("salary_from").cast("double").alias("salary_from"),
            functions.col("salary_to").cast("double").alias("salary_to"),
            "currency",
            (functions.col("gross") == "true").alias("gross"),
            "experience",
            "schedule",
            "employment",
            "key_skills",
            functions.coalesce(skills["skills"], functions.array().cast("array<string>")).alias("skills"),
        )
    )

    salary_in_currency = (
        functions.when(
            functions.col("salary_from").isNotNull() & functions.col("salary_to").isNotNull(),
            (functions.col("salary_from") + functions.col("salary_to")) / 2,
        )
        .when(functions.col("salary_from").isNotNull(), functions.col("salary_from"))
        .otherwise(functions.col("salary_to"))
    )
    net_share = functions.when(functions.col("gross"), functions.lit(common.NET_SALARY_SHARE)).otherwise(functions.lit(1.0))

    return typed.withColumn("salary_rub", salary_in_currency * rub_per_currency_expression() * net_share)


def main():
    log = common.StageLog("02_silver")
    spark = common.create_spark_session("hw6-silver")

    typed = typed_vacancies(spark).cache()
    checked, checks = quality.apply_checks(typed)
    checked = checked.cache()

    log(f"segment: {common.VARIANT_ROLE}")
    log(f"{common.BRONZE_VACANCIES}: {spark.table(common.BRONZE_VACANCIES).count()} rows, segment rows: {typed.count()}")

    log("== data quality checks")
    summary = quality.summarize(checked, checks)
    log.table(
        ["check", "on failure", "checked", "failed"],
        summary,
    )
    RESULTS = common.RESULTS_DIR
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / "quality_checks.csv", "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["check", "on_failure", "checked", "failed"])
        writer.writerows(summary)

    drop_conditions = [functions.col(f"check_{name}") for name, _, action in checks if action == quality.DROP_ROW]
    exclude_conditions = [functions.col(f"check_{name}") for name, _, action in checks if action == quality.EXCLUDE_SALARY]
    keep_row = functions.lit(True)
    for condition in drop_conditions:
        keep_row = keep_row & condition
    salary_valid = functions.col("salary_rub").isNotNull()
    for condition in exclude_conditions:
        salary_valid = salary_valid & condition

    silver = checked.filter(keep_row).withColumn("salary_valid", salary_valid).select(*SILVER_COLUMNS)
    silver.writeTo(common.SILVER_VACANCIES).using("iceberg").partitionedBy(partitioning.months("published_at")).createOrReplace()

    stored = spark.table(common.SILVER_VACANCIES)
    stored_rows = stored.count()
    with_salary = stored.filter("salary_from IS NOT NULL OR salary_to IS NOT NULL").count()
    valid_salary = stored.filter("salary_valid").count()
    log("== silver table")
    log(f"{common.SILVER_VACANCIES}: {stored_rows} rows (dropped by checks: {typed.count() - stored_rows})")
    log(f"vacancies with a salary: {with_salary}, of them valid for medians: {valid_salary}")
    log(f"median net salary of all valid salaries: {stored.filter('salary_valid').agg(functions.median('salary_rub')).collect()[0][0]:.1f}")

    log("== silver columns")
    log.table(["column", "type"], stored.dtypes)

    log("== partitions (month of publication)")
    partitions = spark.sql(f"SELECT partition, record_count, file_count FROM {common.SILVER_VACANCIES}.partitions").collect()
    rows = []
    for row in sorted(partitions, key=lambda item: item.partition[0]):
        months_since_epoch = row.partition[0]
        month = f"{1970 + months_since_epoch // 12}-{months_since_epoch % 12 + 1:02d}"
        rows.append((month, row.record_count, row.file_count))
    log.table(["published month", "records", "files"], rows)

    log("== sample rows")
    sample = stored.select("vacancy_id", "published_at", "salary_rub", "skills").orderBy("vacancy_id").limit(3).collect()
    for row in sample:
        log(f"{row.vacancy_id}  {row.published_at:%Y-%m-%d}  salary_rub={row.salary_rub}  skills={list(row.skills)[:5]}")

    spark.stop()


if __name__ == "__main__":
    main()
