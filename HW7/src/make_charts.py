import csv

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as pyplot

import DataEngineering.HW7.src.common as common


def main():
    with open(common.METRICS_FILE, encoding="utf-8") as file:
        rows = list(csv.DictReader(file))

    elapsed = [int(row["elapsed_s"]) for row in rows]
    lag = [int(row["lag"]) for row in rows]
    processed = [int(row["processed"]) for row in rows]
    sink_lag = [int(row["sink_lag"]) for row in rows]
    stopped = [int(row["elapsed_s"]) for row in rows if row["phase"] == "stopped"]

    figure, axis = pyplot.subplots(figsize=(9, 5.4))
    axis.plot(elapsed, lag, label="lag of the decision service (topic vacancies)", color="#d62728")
    axis.plot(elapsed, sink_lag, label="lag of the Iceberg sink (topic answers)", color="#2ca02c")
    axis.plot(elapsed, processed, label="vacancies processed", color="#4c78a8", linestyle="--")
    
    if stopped:
        axis.axvspan(min(stopped), max(stopped), color="#999999", alpha=0.25, label="decision service stopped")
    
    crashes = [int(row["elapsed_s"]) for row in rows if row["event"] == "crash"]
    
    for moment in crashes:
        axis.axvline(moment, color="#ff7f0e", linestyle=":", label="injected crash")

    axis.set_xlabel("seconds since the producer started")
    axis.set_ylabel("messages")
    axis.set_title("Progress and lag of the streaming pipeline")
    axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.15), ncol=2)
    axis.grid(alpha=0.3)

    figure.tight_layout()
    figure.savefig("report/images/lag_progress.png", dpi=150)


if __name__ == "__main__":
    main()
