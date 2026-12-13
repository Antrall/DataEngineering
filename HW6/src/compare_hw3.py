import csv

import pandas
from pyiceberg.expressions import EqualTo

import DataEngineering.HW6.src.common as common


TAG_NAME = "hw3"
MIN_SINGLE_SALARIED = 300
MIN_PAIR_SALARIED = 100
MIN_TRIPLE_SALARIED = 60
TOLERANCE = 0.05
HW3_ANALYSIS_DIR = common.HW3_RESULTS_DIR / "analysis"
HW3_COUNTS_DIR = common.HW3_RESULTS_DIR / "duckdb"
HW3_EFFECT_FILES = {
    ("pairs", "raise"): "pair_effect_up.csv",
    ("pairs", "lower"): "pair_effect_down.csv",
    ("triples", "raise"): "triple_effect_up.csv",
    ("triples", "lower"): "triple_effect_down.csv",
}


def load_gold(catalog):
    table = catalog.load_table(common.GOLD_STACKS.split(".", 1)[1])
    frame = table.scan().to_pandas()

    return table, frame


def overall_median(catalog):
    silver = catalog.load_table(common.SILVER_VACANCIES.split(".", 1)[1])
    salaries = silver.scan(row_filter=EqualTo("salary_valid", True), selected_fields=("salary_rub",)).to_pandas()

    return float(salaries["salary_rub"].median())


def compare_counts(log, gold):
    rows = []
    for stack_size, file_name in ((1, "skills_1.csv"), (2, "skills_2.csv"), (3, "skills_3.csv")):
        hw3 = pandas.read_csv(HW3_COUNTS_DIR / file_name)
        skill_columns = [column for column in hw3.columns if column != "vacancies"]
        hw3_counts = {" + ".join(row[column] for column in skill_columns): row["vacancies"] for _, row in hw3.iterrows()}
        gold_counts = dict(zip(gold[gold.stack_size == stack_size]["stack"], gold[gold.stack_size == stack_size]["vacancy_count"]))
        identical = hw3_counts == {stack: int(count) for stack, count in gold_counts.items()}
        rows.append((stack_size, len(hw3_counts), len(gold_counts), identical))
    log.table(["stack size", "rows in HW3", "rows in gold", "identical"], rows)

    return all(row[3] for row in rows)


def single_median_table(gold, overall):
    singles = gold[(gold.stack_size == 1) & (gold.salaried_count >= MIN_SINGLE_SALARIED)].copy()
    singles["delta_to_overall"] = singles["median_salary"] - overall

    return singles.sort_values(["median_salary", "stack"], ascending=[False, True])


def compare_single_medians(log, gold, overall):
    hw3 = pandas.read_csv(HW3_ANALYSIS_DIR / "skill_median.csv")
    mine = single_median_table(gold, overall)

    identical = (
        list(hw3["skill"]) == list(mine["stack"])
        and list(hw3["vacancy_count"]) == list(mine["salaried_count"])
        and all(abs(hw3["median_salary"] - mine["median_salary"].values) < TOLERANCE)
        and all(abs(hw3["delta_to_overall"] - mine["delta_to_overall"].values) < TOLERANCE)
    )
    log(f"single skills with at least {MIN_SINGLE_SALARIED} salaries: HW3 {len(hw3)} rows, gold {len(mine)} rows, identical: {identical}")

    return identical, mine.head(10)


def pair_effects(gold, overall):
    singles = gold[gold.stack_size == 1].set_index("stack")
    pairs = gold[(gold.stack_size == 2) & (gold.salaried_count >= MIN_PAIR_SALARIED)]

    rows = []
    for _, pair in pairs.iterrows():
        first, second = pair["skills"]
        base = first if singles.at[first, "salaried_count"] >= singles.at[second, "salaried_count"] else second
        base_median = singles.at[base, "median_salary"]
        rows.append((pair["stack"], pair["salaried_count"], pair["median_salary"], base, base_median, pair["median_salary"] - base_median, pair["median_salary"] - overall))

    return pandas.DataFrame(rows, columns=["stack", "vacancy_count", "median_salary", "base", "base_median_salary", "delta_to_base", "delta_to_overall"])


def triple_effects(gold, overall):
    singles = gold[gold.stack_size == 1].set_index("stack")
    pairs = gold[gold.stack_size == 2].set_index("stack")
    triples = gold[(gold.stack_size == 3) & (gold.salaried_count >= MIN_TRIPLE_SALARIED)]

    rows = []
    for _, triple in triples.iterrows():
        skills = list(triple["skills"])
        counts = [singles.at[skill, "salaried_count"] for skill in skills]
        if counts[0] <= counts[1] and counts[0] <= counts[2]:
            rarest = 0
        elif counts[1] <= counts[2]:
            rarest = 1
        else:
            rarest = 2
        base_pair = " + ".join(skill for index, skill in enumerate(skills) if index != rarest)
        base_median = pairs.at[base_pair, "median_salary"]
        rows.append((triple["stack"], triple["salaried_count"], triple["median_salary"], base_pair, base_median, triple["median_salary"] - base_median, triple["median_salary"] - overall))

    return pandas.DataFrame(rows, columns=["stack", "vacancy_count", "median_salary", "base", "base_median_salary", "delta_to_base", "delta_to_overall"])


def top_effects(effects, direction):
    ascending = direction == "lower"

    return effects.sort_values(["delta_to_base", "stack"], ascending=[ascending, True]).head(10)


def compare_effects(log, gold, overall):
    effects = {
        "pairs": pair_effects(gold, overall),
        "triples": triple_effects(gold, overall),
    }
    verdicts = []
    for (kind, direction), file_name in HW3_EFFECT_FILES.items():
        hw3 = pandas.read_csv(HW3_ANALYSIS_DIR / file_name)
        mine = top_effects(effects[kind], direction)
        identical = (
            list(hw3.iloc[:, 0]) == list(mine["stack"])
            and list(hw3["vacancy_count"]) == list(mine["vacancy_count"])
            and list(hw3["base"]) == list(mine["base"])
            and all(abs(hw3["median_salary"].values - mine["median_salary"].values) < TOLERANCE)
            and all(abs(hw3["delta_to_base"].values - mine["delta_to_base"].values) < TOLERANCE)
            and all(abs(hw3["delta_to_overall"].values - mine["delta_to_overall"].values) < TOLERANCE)
        )
        verdicts.append(identical)
        log(f"== {kind}, top 10 that {direction} the salary relative to the base: identical to HW3 {file_name}: {identical}")
        log.table(
            ["stack", "with salary", "median", "base", "delta to base"],
            [(row.stack, int(row.vacancy_count), row.median_salary, row.base, row.delta_to_base) for row in mine.itertuples()],
        )

    return all(verdicts)


def save_top10(gold):
    common.RESULTS_DIR.mkdir(exist_ok=True)
    with open(common.RESULTS_DIR / "gold_top10_v1.csv", "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["stack_size", "stack", "vacancy_count", "salaried_count", "median_salary"])
        for stack_size in (1, 2, 3):
            ranked = gold[(gold.stack_size == stack_size) & gold.median_salary.notna()].sort_values(["median_salary", "stack"], ascending=[False, True]).head(10)
            for row in ranked.itertuples():
                writer.writerow([stack_size, row.stack, row.vacancy_count, row.salaried_count, round(row.median_salary, 1)])


def main():
    log = common.StageLog("04_compare_hw3")
    catalog = common.load_catalog()
    table, gold = load_gold(catalog)
    overall = overall_median(catalog)
    snapshot = table.current_snapshot()
    log(f"{common.GOLD_STACKS}: current snapshot {snapshot.snapshot_id}, min_salaried_vacancies = {snapshot.summary.additional_properties.get('min_salaried_vacancies')}")
    log(f"median of all valid salaries (silver): {overall:.1f}")

    log("== vacancy counts of all stacks against HW3 (results/duckdb/skills_N.csv)")
    counts_identical = compare_counts(log, gold)

    log("== medians of single skills against HW3 (results/analysis/skill_median.csv)")
    medians_identical, _ = compare_single_medians(log, gold, overall)

    effects_identical = compare_effects(log, gold, overall)

    save_top10(gold)
    all_identical = counts_identical and medians_identical and effects_identical
    log("== summary")
    log(f"counts identical: {counts_identical}, single medians identical: {medians_identical}, effect lists identical: {effects_identical}")

    table.manage_snapshots().create_tag(snapshot.snapshot_id, TAG_NAME).commit()
    table = catalog.load_table(common.GOLD_STACKS.split(".", 1)[1])
    log(f"tag '{TAG_NAME}' set on snapshot {table.refs()[TAG_NAME].snapshot_id}; all comparisons identical: {all_identical}")


if __name__ == "__main__":
    main()
