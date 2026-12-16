import csv
import os
import random
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

import DataEngineering.HW7.src.common as common
import DataEngineering.HW7.src.producer as producer
import DataEngineering.HW7.src.setup_topics as setup_topics


STOP_AFTER = 75
CRASH_OFFSET = 120
DOWNTIME_SECONDS = 120
SAMPLE_SECONDS = 2
PROGRESS_SECONDS = 20
TIMEOUT_SECONDS = 20 * 60


class Monitor:
    def __init__(self):
        config = {"bootstrap.servers": common.BOOTSTRAP_SERVERS}
        self.decision = Consumer({**config, "group.id": common.DECISION_GROUP})
        self.sink = Consumer({**config, "group.id": common.SINK_GROUP})
        self.vacancies = TopicPartition(common.VACANCIES_TOPIC, 0)
        self.answers = TopicPartition(common.ANSWERS_TOPIC, 0)

    def end_offset(self, partition):
        return self.decision.get_watermark_offsets(partition, timeout=10, cached=False)[1]

    def committed(self, consumer, partition):
        offset = consumer.committed([TopicPartition(partition.topic, 0)], timeout=10)[0].offset

        return max(offset, 0)

    def sample(self):
        produced = self.end_offset(self.vacancies)
        processed = self.committed(self.decision, self.vacancies)
        answers = self.end_offset(self.answers)
        written = self.committed(self.sink, self.answers)

        return produced, processed, answers, written

    def close(self):
        self.decision.close()
        self.sink.close()


def spawn(script, log_name, environment=None):
    log_file = open(common.LOGS_DIR / log_name, "w", encoding="utf-8")

    return subprocess.Popen(
        [sys.executable, str(Path("src") / script)],
        stdout=log_file,
        stderr=subprocess.DEVNULL,
        env={**os.environ, **(environment or {})},
    )


def show_group_lags(log):
    log.group(common.DECISION_GROUP)
    log.group(common.SINK_GROUP)


def main():
    common.RESULTS_DIR.mkdir(exist_ok=True)
    log = common.StageLog("03_pipeline")

    log("== reset: topics, consumer groups and the answers table")
    setup_topics.reset()
    monitor = Monitor()

    metrics = []
    started = time.monotonic()

    def record(phase, event=""):
        produced, processed, answers, written = monitor.sample()
        elapsed = round(time.monotonic() - started)
        metrics.append((elapsed, phase, event, produced, processed, produced - processed, answers, written, answers - written))

        return elapsed, produced, processed, answers, written

    def run_phase(phase, until):
        last_progress = -PROGRESS_SECONDS
        while True:
            elapsed, produced, processed, answers, written = record(phase)
            if elapsed - last_progress >= PROGRESS_SECONDS:
                log(f"t = {elapsed:>3} s: processed {processed}, lag of {common.DECISION_GROUP} {produced - processed}, written to Iceberg {written}")
                last_progress = elapsed
            if until(elapsed, produced, processed, answers, written):
                return
            if elapsed > TIMEOUT_SECONDS:
                raise TimeoutError(phase)
            time.sleep(SAMPLE_SECONDS)

    sink = spawn("sink.py", "sink.log")
    service = spawn("decision_service.py", "decision_service_run1.log")
    time.sleep(5)

    log("== producer")
    producer.send_batch(log)
    record("running")
    log("== groups right after the producer finished")
    show_group_lags(log)

    log(f"== run 1: waiting until {STOP_AFTER} vacancies are processed")
    run_phase("running", lambda elapsed, produced, processed, answers, written: processed >= STOP_AFTER)

    delay = random.uniform(0, common.PAUSE_SECONDS)
    log(f"== the stop is requested {delay:.1f} s after the confirmed position reached {STOP_AFTER}, at a random moment of the next vacancy")
    time.sleep(delay)
    service.kill()
    service.wait()
    stopped_at = record("stopped", "stop")[2]
    log(f"== decision service stopped by force, committed position {stopped_at}")
    show_group_lags(log)

    log(f"== pause {DOWNTIME_SECONDS} s: the service is down, the producer has nothing new, the sink drains the answers topic")
    pause_started = time.monotonic()
    run_phase("stopped", lambda elapsed, produced, processed, answers, written: time.monotonic() - pause_started >= DOWNTIME_SECONDS)
    show_group_lags(log)

    log(f"== run 2: decision service started again, a crash is injected after publishing the answer for offset {CRASH_OFFSET} and before committing it")
    service = spawn("decision_service.py", "decision_service_run2.log", {"FAIL_AT_OFFSET": str(CRASH_OFFSET)})
    record("running", "restart")
    run_phase("running", lambda elapsed, produced, processed, answers, written: service.poll() is not None)
    service.wait()
    crashed_at = record("running", "crash")[2]
    log(f"== decision service crashed with exit code {service.returncode}, committed position {crashed_at}")
    show_group_lags(log)

    log("== run 3: decision service started again")
    service = spawn("decision_service.py", "decision_service_run3.log")
    record("running", "restart after crash")
    run_phase(
        "running",
        lambda elapsed, produced, processed, answers, written: processed >= common.BATCH_SIZE and written >= answers,
    )

    log("== groups at the end")
    show_group_lags(log)

    service.kill()
    sink.kill()
    service.wait()
    sink.wait()
    monitor.close()

    with open(common.METRICS_FILE, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["elapsed_s", "phase", "event", "vacancies_end", "processed", "lag", "answers_end", "written", "sink_lag"])
        writer.writerows(metrics)

    for number in (2, 3):
        lines = (common.LOGS_DIR / f"decision_service_run{number}.log").read_text(encoding="utf-8").split("\n")
        log(f"== first lines of run {number} of the decision service")
        log("\n".join(lines[:4]))
    log(f"metrics saved to {common.METRICS_FILE.as_posix()} ({len(metrics)} samples)")


if __name__ == "__main__":
    main()
