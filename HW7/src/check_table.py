import uuid

import pandas
from confluent_kafka import Consumer, TopicPartition

import DataEngineering.HW7.src.common as common


SEGMENT_GAP_SECONDS = 30


def read_topic_messages():
    consumer = Consumer(
        {
            "bootstrap.servers": common.BOOTSTRAP_SERVERS,
            "group.id": f"check-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    partition = TopicPartition(common.ANSWERS_TOPIC, 0, 0)
    end = consumer.get_watermark_offsets(partition, timeout=10)[1]
    consumer.assign([partition])

    messages = []
    while len(messages) < end:
        message = consumer.poll(2.0)
        if message is not None and not message.error():
            messages.append((message.offset(), int(message.key().decode("utf-8")), message.timestamp()[1] / 1000))
    consumer.close()

    return messages


def speed_segments(timestamps):
    moments = sorted(timestamps)
    segments = [[moments[0]]]
    for previous, current in zip(moments, moments[1:]):
        if current - previous > SEGMENT_GAP_SECONDS:
            segments.append([])
        segments[-1].append(current)

    rows = []
    for number, segment in enumerate(segments, start=1):
        span = segment[-1] - segment[0]
        intervals = len(segment) - 1
        rows.append((number, len(segment), intervals, round(span, 1), round(60 * intervals / span, 1) if span else 0.0))

    return rows


def main():
    log = common.StageLog("04_check_table")
    catalog = common.load_catalog()
    table = catalog.load_table(common.ANSWERS_TABLE)
    answers = table.scan().to_pandas().sort_values("vacancy_id").reset_index(drop=True)

    source = pandas.read_csv(common.SOURCE_BATCH_FILE)
    sent_ids = set(source["vacancy_id"])
    stored_ids = list(answers["vacancy_id"])

    log(f"{common.ANSWERS_TABLE}: {len(answers)} rows, vacancies sent: {len(sent_ids)}")
    log(f"missing vacancies: {len(sent_ids - set(stored_ids))}, unexpected vacancies: {len(set(stored_ids) - sent_ids)}")
    log(f"duplicated vacancy_id in the table: {len(stored_ids) - len(set(stored_ids))}")

    topic_messages = read_topic_messages()
    topic_ids = [vacancy_id for _, vacancy_id, _ in topic_messages]
    log(f"topic {common.ANSWERS_TOPIC}: {len(topic_ids)} messages, {len(set(topic_ids))} distinct vacancy_id")
    repeated = sorted(vacancy_id for vacancy_id in set(topic_ids) if topic_ids.count(vacancy_id) > 1)
    if repeated:
        log("== vacancies answered more than once in the topic")
        log.table(
            ["vacancy_id", "offsets in the topic", "rows in the table"],
            [
                (
                    vacancy_id,
                    ", ".join(str(offset) for offset, other_id, _ in topic_messages if other_id == vacancy_id),
                    stored_ids.count(vacancy_id),
                )
                for vacancy_id in repeated
            ],
        )

    log("== answers by grade")
    log.table(["grade", "vacancies"], answers["grade"].value_counts().sort_values(ascending=False).items())
    log("== answers by work format")
    log.table(["work format", "vacancies"], answers["work_format"].value_counts().sort_values(ascending=False).items())

    log(f"== speed of the decision service by the timestamps of the answers in Kafka (a pause of {common.PAUSE_SECONDS} s per vacancy is built in)")
    segments = speed_segments([timestamp for _, _, timestamp in topic_messages])
    log.table(["run", "answers", "intervals", "duration, s", "answers per minute"], segments)

    log("== table snapshots")
    log.table(
        ["snapshot id", "operation", "records"],
        [
            (snapshot.snapshot_id, snapshot.summary.operation.value, snapshot.summary.additional_properties.get("total-records"))
            for snapshot in sorted(table.snapshots(), key=lambda item: item.sequence_number)
        ],
    )

    exported = answers.sort_values("answered_at")[["vacancy_id", "grade", "work_format", "model", "answered_at"]]
    exported.to_csv(common.RESULTS_DIR / "vacancy_answers.csv", index=False, encoding="utf-8")
    log(f"table exported to {(common.RESULTS_DIR / 'vacancy_answers.csv').as_posix()}")

    log("== first rows of the export")
    log.table(
        ["vacancy_id", "grade", "work_format", "model", "answered_at"],
        [tuple(row) for row in exported.head(4).itertuples(index=False)],
    )

    complete = len(answers) == len(sent_ids) and not (sent_ids ^ set(stored_ids)) and len(stored_ids) == len(set(stored_ids))
    log(f"all vacancies are present exactly once: {complete}")


if __name__ == "__main__":
    main()
