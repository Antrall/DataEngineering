import json
import time

import pyarrow
from confluent_kafka import Consumer, TopicPartition
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

import DataEngineering.HW7.src.common as common


BATCH_MESSAGES = 10
FLUSH_SECONDS = 8

ANSWERS_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
)

ARROW_SCHEMA = pyarrow.schema(
    [
        pyarrow.field("vacancy_id", pyarrow.int64(), nullable=False),
        pyarrow.field("grade", pyarrow.string()),
        pyarrow.field("work_format", pyarrow.string()),
        pyarrow.field("model", pyarrow.string()),
        pyarrow.field("answered_at", pyarrow.string()),
    ]
)


def open_table(catalog):
    catalog.create_namespace_if_not_exists(common.ANSWERS_NAMESPACE)

    return catalog.create_table_if_not_exists(common.ANSWERS_TABLE, schema=ANSWERS_SCHEMA)


def write_batch(table, answers):
    latest = {answer["vacancy_id"]: answer for answer in answers}
    rows = pyarrow.Table.from_pylist(list(latest.values()), schema=ARROW_SCHEMA)
    table.upsert(rows, join_cols=["vacancy_id"])


def main():
    schema = common.load_schema("answers")
    catalog = common.load_catalog()
    table = open_table(catalog)

    consumer = Consumer(
        {
            "bootstrap.servers": common.BOOTSTRAP_SERVERS,
            "group.id": common.SINK_GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([common.ANSWERS_TOPIC])
    print(f"sink started: group {common.SINK_GROUP}, table {common.ANSWERS_TABLE}", flush=True)

    answers = []
    last_offset = None
    batch_started = None

    try:
        while True:
            message = consumer.poll(1.0)
            if message is not None and not message.error():
                answer = json.loads(message.value().decode("utf-8"))
                common.validate(answer, schema)
                answers.append(answer)
                last_offset = message.offset()
                batch_started = batch_started or time.monotonic()

            due = batch_started is not None and time.monotonic() - batch_started >= FLUSH_SECONDS
            if answers and (len(answers) >= BATCH_MESSAGES or due):
                table = catalog.load_table(common.ANSWERS_TABLE)
                write_batch(table, answers)
                consumer.commit(offsets=[TopicPartition(common.ANSWERS_TOPIC, 0, last_offset + 1)], asynchronous=False)
                print(
                    f"written {len(answers)} answers (vacancy_id {answers[0]['vacancy_id']} ... {answers[-1]['vacancy_id']}), committed offset {last_offset + 1}",
                    flush=True,
                )
                answers = []
                batch_started = None
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
