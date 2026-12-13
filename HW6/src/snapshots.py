import csv

import DataEngineering.HW6.src.common as common
import DataEngineering.HW6.src.gold as gold


TAG_NAME = "hw3"
OLD_MIN_SALARIED = 30
NEW_MIN_SALARIED = 10


def compare_versions(log, spark):
    old = f"{common.GOLD_STACKS} VERSION AS OF '{TAG_NAME}'"
    new = common.GOLD_STACKS

    rows = spark.sql(
        f"""
        SELECT
            new.stack_size AS stack_size,
            count(*) AS stacks,
            sum(CASE WHEN old.median_salary IS NOT NULL THEN 1 ELSE 0 END) AS median_old,
            sum(CASE WHEN new.median_salary IS NOT NULL THEN 1 ELSE 0 END) AS median_new,
            sum(CASE WHEN old.median_salary IS NULL AND new.median_salary IS NOT NULL THEN 1 ELSE 0 END) AS gained,
            sum(CASE WHEN old.median_salary IS NOT NULL AND new.median_salary IS NULL THEN 1 ELSE 0 END) AS lost,
            sum(CASE WHEN old.median_salary IS NOT NULL AND new.median_salary <> old.median_salary THEN 1 ELSE 0 END) AS changed
        FROM (SELECT * FROM {new}) AS new
        JOIN (SELECT * FROM {old}) AS old ON old.stack = new.stack AND old.stack_size = new.stack_size
        GROUP BY new.stack_size
        ORDER BY new.stack_size
        """
    ).collect()
    log.table(
        ["stack size", "stacks", "median in hw3", "median now", "gained", "lost", "changed"],
        [(row.stack_size, row.stacks, row.median_old, row.median_new, row.gained, row.lost, row.changed) for row in rows],
    )

    return rows


def top10_overlap(log, spark):
    old = f"{common.GOLD_STACKS} VERSION AS OF '{TAG_NAME}'"
    summary = []
    for stack_size, title in gold.SLICES.items():
        old_top = [row.stack for row in spark.sql(gold.TOP_QUERY.format(table=old, stack_size=stack_size)).collect()]
        new_rows = spark.sql(gold.TOP_QUERY.format(table=common.GOLD_STACKS, stack_size=stack_size)).collect()
        new_top = [row.stack for row in new_rows]
        summary.append((title, len(set(old_top) & set(new_top)), len(set(new_top) - set(old_top))))

        log(f"== top 10 by median, {title}: current version")
        log.table(
            ["stack", "vacancies", "with salary", "median salary"],
            [(row.stack, row.vacancy_count, row.salaried_count, row.median_salary) for row in new_rows],
        )

    log("== top 10 by median: overlap of version 'hw3' and the current version")
    log.table(["slice", "same stacks", "new stacks"], summary)

    return summary


def show_gained_examples(log, spark):
    old = f"{common.GOLD_STACKS} VERSION AS OF '{TAG_NAME}'"
    rows = spark.sql(
        f"""
        SELECT new.stack, new.salaried_count, old.median_salary AS median_old, new.median_salary AS median_now
        FROM {common.GOLD_STACKS} AS new
        JOIN (SELECT * FROM {old}) AS old ON old.stack = new.stack AND old.stack_size = new.stack_size
        WHERE new.stack_size = 2 AND old.median_salary IS NULL AND new.median_salary IS NOT NULL
        ORDER BY new.salaried_count DESC, new.stack
        LIMIT 5
        """
    ).collect()
    log("== pairs that got a median only after the rule changed (the most frequent ones)")
    log.table(
        ["stack", "with salary", "median in hw3", "median now"],
        [(row.stack, row.salaried_count, row.median_old, row.median_now) for row in rows],
    )


def main():
    log = common.StageLog("05_snapshots")
    spark = common.create_spark_session("hw6-snapshots")
    catalog = common.load_catalog()

    log(f"rule change: median shown from {OLD_MIN_SALARIED} vacancies with a salary -> from {NEW_MIN_SALARIED}")
    snapshot_id = gold.write_gold(spark, NEW_MIN_SALARIED)
    log(f"{common.GOLD_STACKS}: new snapshot {snapshot_id} written")

    log("== snapshot history of the gold table (PyIceberg)")
    table = catalog.load_table(common.GOLD_STACKS.split(".", 1)[1])
    references = {}
    for name, reference in table.refs().items():
        references.setdefault(reference.snapshot_id, []).append(name)
    rows = []
    for snapshot in sorted(table.snapshots(), key=lambda item: item.sequence_number):
        summary = snapshot.summary
        rows.append(
            (
                snapshot.snapshot_id,
                str(summary.operation.value),
                summary.additional_properties.get("min_salaried_vacancies", "-"),
                summary.additional_properties.get("total-records", "-"),
                ", ".join(references.get(snapshot.snapshot_id, [])),
            )
        )
    log.table(["snapshot id", "operation", "min salaried", "records", "refs"], rows)

    log(f"== version '{TAG_NAME}' against the current version of the gold table (Spark SQL)")
    comparison = compare_versions(log, spark)
    show_gained_examples(log, spark)
    top10_overlap(log, spark)

    with open(common.RESULTS_DIR / "gold_versions_comparison.csv", "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["stack_size", "stacks", "median_in_hw3", "median_now", "gained", "lost", "changed"])
        for row in comparison:
            writer.writerow([row.stack_size, row.stacks, row.median_old, row.median_new, row.gained, row.lost, row.changed])

    old_table = table.scan(snapshot_id=table.refs()[TAG_NAME].snapshot_id).to_pandas()
    current_table = table.scan().to_pandas()
    log("== the same read through PyIceberg (scan by snapshot)")
    log(f"version '{TAG_NAME}': {len(old_table)} rows, {int(old_table.median_salary.notna().sum())} with a median")
    log(f"current version: {len(current_table)} rows, {int(current_table.median_salary.notna().sum())} with a median")

    spark.stop()


if __name__ == "__main__":
    main()
