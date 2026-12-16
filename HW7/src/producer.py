import csv
import json
from datetime import datetime

from confluent_kafka import Producer

import DataEngineering.HW7.src.common as common


def read_batch():
    with open(common.SOURCE_BATCH_FILE, encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def send_batch(log):
    schema = common.load_schema("vacancies")
    batch = read_batch()
    producer = Producer(
        {
            "bootstrap.servers": common.BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
        }
    )

    for row in batch:
        message = {
            "vacancy_id": int(row["vacancy_id"]),
            "name": row["name"],
            "description": row["description"],
            "sent_at": datetime.now().isoformat(timespec="seconds"),
        }
        common.validate(message, schema)
        producer.produce(
            common.VACANCIES_TOPIC,
            key=str(message["vacancy_id"]),
            value=json.dumps(message, ensure_ascii=False),
        )
        producer.poll(0)

    producer.flush()
    log(f"producer: {len(batch)} vacancies sent to topic {common.VACANCIES_TOPIC}, first {batch[0]['vacancy_id']}, last {batch[-1]['vacancy_id']}")

    return len(batch)


def main():
    send_batch(common.StageLog("producer"))


if __name__ == "__main__":
    main()
