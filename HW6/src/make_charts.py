import csv

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as pyplot

import DataEngineering.HW6.src.common as common


SLICE_TITLES = {
    "1": "single skills",
    "2": "pairs",
    "3": "triples",
}


def main():
    with open(common.RESULTS_DIR / "gold_versions_comparison.csv", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))

    labels = [SLICE_TITLES[row["stack_size"]] for row in rows]
    before = [int(row["median_in_hw3"]) for row in rows]
    after = [int(row["median_now"]) for row in rows]
    positions = range(len(rows))
    width = 0.38

    figure, axis = pyplot.subplots(figsize=(8, 4.5))
    bars_before = axis.bar([position - width / 2 for position in positions], before, width, label="rule: 30 salaries (version hw3)", color="#4c78a8")
    bars_after = axis.bar([position + width / 2 for position in positions], after, width, label="rule: 10 salaries (current)", color="#f58518")
    for bars in (bars_before, bars_after):
        for bar in bars:
            axis.annotate(str(int(bar.get_height())), (bar.get_x() + bar.get_width() / 2, bar.get_height()), ha="center", va="bottom", fontsize=9)

    axis.set_xticks(list(positions))
    axis.set_xticklabels(labels)
    axis.set_yscale("log")
    axis.set_ylabel("stacks with a median (log scale)")
    axis.set_title("How many stacks show a median salary")
    axis.legend()
    figure.tight_layout()
    figure.savefig("report/images/stacks_with_median.png", dpi=150)


if __name__ == "__main__":
    main()
