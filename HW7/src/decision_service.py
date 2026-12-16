import json
import os
import time
from datetime import datetime

from confluent_kafka import Consumer, Producer

import DataEngineering.HW7.src.common as common
import DataEngineering.HW7.src.rules as rules


def report_assignment(consumer, partitions):
    for partition in consumer.committed(partitions, timeout=10):
        committed = partition.offset if partition.offset >= 0 else None
        start = committed if committed is not None else 0
        print(
            f"partition {partition.partition} assigned: committed offset {committed if committed is not None else 'none'}, reading from offset {start}",
            flush=True,
        )


def main():
    fail_at_offset = int(os.environ.get("FAIL_AT_OFFSET", "-1"))
    vacancy_schema = common.load_schema("vacancies")
    answer_schema = common.load_schema("answers")

    consumer = Consumer(
        {
            "bootstrap.servers": common.BOOTSTRAP_SERVERS,
            "group.id": common.DECISION_GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": common.BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    consumer.subscribe([common.VACANCIES_TOPIC], on_assign=report_assignment)
    print(f"decision service started: model {rules.MODEL_NAME}, group {common.DECISION_GROUP}, pause {common.PAUSE_SECONDS} s per vacancy", flush=True)

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                print(f"consumer error: {message.error()}", flush=True)
                continue

            vacancy = json.loads(message.value().decode("utf-8"))
            common.validate(vacancy, vacancy_schema)

            print(f"offset {message.offset()}: received vacancy {vacancy['vacancy_id']}", flush=True)
            time.sleep(common.PAUSE_SECONDS)
            grade, work_format = rules.classify(vacancy["name"], vacancy["description"])

            answer = {
                "vacancy_id": vacancy["vacancy_id"],
                "grade": grade,
                "work_format": work_format,
                "model": rules.MODEL_NAME,
                "answered_at": datetime.now().isoformat(timespec="seconds"),
            }
            common.validate(answer, answer_schema)
            producer.produce(
                common.ANSWERS_TOPIC,
                key=str(answer["vacancy_id"]),
                value=json.dumps(answer, ensure_ascii=False),
            )
            producer.flush()
            if message.offset() == fail_at_offset:
                print(f"offset {message.offset()}: answer for vacancy {answer['vacancy_id']} published, simulated crash before committing the position", flush=True)
                os._exit(1)
            consumer.commit(message=message, asynchronous=False)

            print(f"offset {message.offset()}: answered vacancy {answer['vacancy_id']}, grade {grade}, work format {work_format}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
