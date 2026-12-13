from datetime import date, datetime

from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import DataEngineering.HW6.src.common as common
import DataEngineering.HW6.src.quality as quality


SCHEMA = StructType(
    [
        StructField("case_name", StringType()),
        StructField("raw_vacancy_id", StringType()),
        StructField("raw_published_at", StringType()),
        StructField("raw_salary_from", StringType()),
        StructField("raw_salary_to", StringType()),
        StructField("vacancy_id", LongType()),
        StructField("snapshot_date", DateType()),
        StructField("published_at", TimestampType()),
        StructField("name", StringType()),
        StructField("role", StringType()),
        StructField("salary_from", DoubleType()),
        StructField("salary_to", DoubleType()),
        StructField("currency", StringType()),
        StructField("salary_rub", DoubleType()),
        StructField("key_skills", StringType()),
        StructField("skills", ArrayType(StringType())),
    ]
)

GOOD = {
    "raw_vacancy_id": "1",
    "raw_published_at": "2024-05-01T10:00:00+0300",
    "raw_salary_from": "100000",
    "raw_salary_to": "150000",
    "vacancy_id": 1,
    "snapshot_date": date(2024, 6, 1),
    "published_at": datetime(2024, 5, 1, 7, 0),
    "name": "Разработчик C++",
    "role": common.VARIANT_ROLE,
    "salary_from": 100000.0,
    "salary_to": 150000.0,
    "currency": "RUR",
    "salary_rub": 125000.0,
    "key_skills": "C++, Git",
    "skills": ["C++", "Git"],
}

CASES = [
    ("good row", {}, []),
    ("salary 50 rubles", {"salary_rub": 50.0}, ["salary_in_range"]),
    ("salary 9 000 000 rubles", {"salary_rub": 9_000_000.0}, ["salary_in_range"]),
    ("salary_from greater than salary_to", {"salary_from": 200000.0, "salary_to": 100000.0}, ["salary_bounds_ordered"]),
    ("unknown currency", {"currency": "GBP"}, ["salary_currency_known"]),
    ("published in the future", {"published_at": datetime(2031, 1, 1, 7, 0), "snapshot_date": date(2031, 2, 1)}, ["published_not_in_future"]),
    ("published after the snapshot", {"published_at": datetime(2024, 7, 1, 7, 0)}, ["published_not_in_future"]),
    ("empty name", {"name": " "}, ["required_fields_present"]),
    ("no skills", {"key_skills": None, "skills": []}, ["skills_present"]),
    ("skill with spaces", {"skills": ["C++", " Git"]}, ["skills_converted_correctly"]),
    ("duplicated skill", {"skills": ["C++", "C++", "Git"]}, ["skills_converted_correctly"]),
    ("date did not parse", {"published_at": None}, ["published_not_in_future", "required_fields_present", "types_converted_correctly"]),
    ("salary did not parse", {"salary_from": None, "raw_salary_from": "12o000"}, ["types_converted_correctly"]),
    ("same vacancy_id, first copy", {"vacancy_id": 100}, ["vacancy_id_unique"]),
    ("same vacancy_id, second copy", {"vacancy_id": 100}, ["vacancy_id_unique"]),
]


def main():
    log = common.StageLog("02b_quality_selftest")
    spark = common.create_spark_session("hw6-quality-selftest")

    rows = []
    for index, (case_name, changes, _) in enumerate(CASES):
        row = dict(GOOD)
        row.update(changes)
        row["case_name"] = case_name
        row["vacancy_id"] = changes.get("vacancy_id", index + 1)
        rows.append(tuple(row[field.name] for field in SCHEMA.fields))

    frame = spark.createDataFrame(rows, SCHEMA)
    checked, checks = quality.apply_checks(frame)

    log("== every check must fire on a deliberately broken row and stay silent on a good one")
    report = []
    all_as_expected = True
    for row in checked.orderBy("vacancy_id").collect():
        failed = [name for name, _, _ in checks if not row[f"check_{name}"]]
        expected = next(expected for case_name, _, expected in CASES if case_name == row["case_name"])
        as_expected = sorted(failed) == sorted(expected)
        all_as_expected = all_as_expected and as_expected
        report.append((row["case_name"], ", ".join(failed) or "-", "ok" if as_expected else "MISMATCH"))
    log.table(["case", "failed checks", "result"], report)

    fired = {name for _, failed, _ in report for name in failed.split(", ")}
    never_fired = [name for name, _, _ in checks if name not in fired]
    log(f"checks that fired at least once: {len(checks) - len(never_fired)} of {len(checks)}")
    log(f"all cases as expected: {all_as_expected}")

    spark.stop()


if __name__ == "__main__":
    main()
