import subprocess
import time

from confluent_kafka.admin import AdminClient, NewTopic
from pyiceberg.exceptions import NoSuchTableError

import DataEngineering.HW7.src.common as common


TOPICS = [common.VACANCIES_TOPIC, common.ANSWERS_TOPIC]
GROUPS = [common.DECISION_GROUP, common.SINK_GROUP]
ATTEMPTS = 30


def existing_topics(admin):
    return set(admin.list_topics(timeout=10).topics)


def delete_topics(admin):
    present = [topic for topic in TOPICS if topic in existing_topics(admin)]
    if not present:
        return

    for future in admin.delete_topics(present).values():
        future.result()

    for _ in range(ATTEMPTS):
        if not set(present) & existing_topics(admin):
            return
        time.sleep(1)


def delete_groups(admin):
    for future in admin.delete_consumer_groups(GROUPS).values():
        try:
            future.result()
        except Exception:
            pass


def create_topics(admin):
    for _ in range(ATTEMPTS):
        futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1) for topic in TOPICS])
        failed = []
        for topic, future in futures.items():
            try:
                future.result()
            except Exception as error:
                failed.append((topic, error))
        if not failed:
            return
        time.sleep(1)

    raise RuntimeError(f"topics were not created: {failed}")


def drop_answers_table():
    catalog = common.load_catalog()
    try:
        catalog.purge_table(common.ANSWERS_TABLE)
    except NoSuchTableError:
        pass


def reset():
    admin = AdminClient({"bootstrap.servers": common.BOOTSTRAP_SERVERS})
    delete_groups(admin)
    delete_topics(admin)
    create_topics(admin)
    drop_answers_table()


def main():
    log = common.StageLog("02_topics")
    admin = AdminClient({"bootstrap.servers": common.BOOTSTRAP_SERVERS})
    missing = [topic for topic in TOPICS if topic not in existing_topics(admin)]
    if missing:
        for future in admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1) for topic in missing]).values():
            future.result()
    log("> docker ps --filter name=kafka")
    log(
        subprocess.run(
            ["docker", "ps", "--filter", f"name={common.KAFKA_CONTAINER}", "--format", "table {{.Names}}\t{{.Image}}"],
            capture_output=True,
            text=True,
            encoding="utf-8",
        ).stdout.strip()
    )
    log(f"broker {common.BOOTSTRAP_SERVERS}: topics created: {', '.join(missing) or 'none, they already exist'}")

    log("> kafka-topics.sh --list")
    log(common.kafka_command("kafka-topics.sh", "--list").strip())

    for topic in TOPICS:
        log(f"> kafka-topics.sh --describe --topic {topic}")
        log(common.kafka_command("kafka-topics.sh", "--describe", "--topic", topic).strip())

    for schema_name in ("vacancies", "answers"):
        schema = common.load_schema(schema_name)
        log(f"== topic {schema_name}: fields")
        log.table(
            ["field", "type", "required"],
            [(field, rule["type"], field in schema["required"]) for field, rule in schema["properties"].items()],
        )


if __name__ == "__main__":
    main()
