import argparse

import pyspark.sql.functions as functions

import DataEngineering.HW6.src.common as common


DEFAULT_MIN_SALARIED = 30
SLICES = {
    1: "single skills",
    2: "pairs of skills",
    3: "triples of skills",
}

VACANCY_SKILLS_QUERY = f"""
CREATE OR REPLACE TEMP VIEW vacancy_skills AS
SELECT
    vacancy_id,
    skill,
    CASE WHEN salary_valid THEN salary_rub END AS salary
FROM (
    SELECT vacancy_id, salary_valid, salary_rub, explode(skills) AS skill
    FROM {common.SILVER_VACANCIES}
)
"""

STACKS_QUERY = """
SELECT
    1 AS stack_size,
    skill AS stack,
    array(skill) AS skills,
    count(*) AS vacancy_count,
    count(salary) AS salaried_count,
    median(salary) AS median_all
FROM vacancy_skills
GROUP BY skill

UNION ALL

SELECT
    2 AS stack_size,
    concat_ws(' + ', first.skill, second.skill) AS stack,
    array(first.skill, second.skill) AS skills,
    count(*) AS vacancy_count,
    count(first.salary) AS salaried_count,
    median(first.salary) AS median_all
FROM vacancy_skills AS first
JOIN vacancy_skills AS second
    ON first.vacancy_id = second.vacancy_id
    AND first.skill < second.skill
GROUP BY first.skill, second.skill

UNION ALL

SELECT
    3 AS stack_size,
    concat_ws(' + ', first.skill, second.skill, third.skill) AS stack,
    array(first.skill, second.skill, third.skill) AS skills,
    count(*) AS vacancy_count,
    count(first.salary) AS salaried_count,
    median(first.salary) AS median_all
FROM vacancy_skills AS first
JOIN vacancy_skills AS second
    ON first.vacancy_id = second.vacancy_id
    AND first.skill < second.skill
JOIN vacancy_skills AS third
    ON first.vacancy_id = third.vacancy_id
    AND second.skill < third.skill
GROUP BY first.skill, second.skill, third.skill
"""

TOP_QUERY = """
SELECT stack, vacancy_count, salaried_count, median_salary
FROM {table}
WHERE stack_size = {stack_size} AND median_salary IS NOT NULL
ORDER BY median_salary DESC, stack
LIMIT 10
"""


def build_stacks(spark, min_salaried):
    spark.sql(VACANCY_SKILLS_QUERY)
    stacks = spark.sql(STACKS_QUERY)

    return stacks.select(
        "stack_size",
        "stack",
        "skills",
        "vacancy_count",
        "salaried_count",
        functions.when(functions.col("salaried_count") >= min_salaried, functions.col("median_all")).alias("median_salary"),
    )


def write_gold(spark, min_salaried):
    stacks = build_stacks(spark, min_salaried)
    writer = stacks.writeTo(common.GOLD_STACKS).option("snapshot-property.min_salaried_vacancies", str(min_salaried))

    if spark.catalog.tableExists(common.GOLD_STACKS):
        writer.overwrite(functions.lit(True))
    else:
        writer.using("iceberg").tableProperty("write.format.default", "parquet").create()

    return spark.sql(f"SELECT snapshot_id FROM {common.GOLD_STACKS}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]


def describe_gold(log, spark, table=common.GOLD_STACKS):
    rows = spark.sql(
        f"""
        SELECT
            stack_size,
            count(*) AS stacks,
            sum(CASE WHEN salaried_count > 0 THEN 1 ELSE 0 END) AS with_salary,
            sum(CASE WHEN median_salary IS NOT NULL THEN 1 ELSE 0 END) AS with_median
        FROM {table}
        GROUP BY stack_size
        ORDER BY stack_size
        """
    ).collect()
    log.table(
        ["stack size", "stacks", "with salary data", "with median"],
        [(row.stack_size, row.stacks, row.with_salary, row.with_median) for row in rows],
    )


def show_top10(log, spark, table=common.GOLD_STACKS):
    for stack_size, title in SLICES.items():
        log(f"== top 10 by median salary: {title}")
        rows = spark.sql(TOP_QUERY.format(table=table, stack_size=stack_size)).collect()
        log.table(
            ["stack", "vacancies", "with salary", "median salary"],
            [(row.stack, row.vacancy_count, row.salaried_count, row.median_salary) for row in rows],
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-salaried", type=int, default=DEFAULT_MIN_SALARIED)
    arguments = parser.parse_args()

    log = common.StageLog("03_gold")
    spark = common.create_spark_session("hw6-gold")

    log(f"rule: a median is shown only if at least {arguments.min_salaried} vacancies of the stack have a salary")
    snapshot_id = write_gold(spark, arguments.min_salaried)
    log(f"{common.GOLD_STACKS}: snapshot {snapshot_id} written")

    log("== gold columns")
    log.table(["column", "type"], spark.table(common.GOLD_STACKS).dtypes)

    log("== stacks by size")
    describe_gold(log, spark)
    show_top10(log, spark)

    spark.stop()


if __name__ == "__main__":
    main()
