import json
import time

import pandas as pd

from config import KAFKA_SERVER, KAFKA_TOPIC, SPOOL_DIR
from generate_data import generate_jobs
from storage import append_jobs


class SpoolQueue:
    # file-based queue used when no Kafka broker is available; same interface: send() and poll()
    name = "local-spool (no Kafka broker found)"

    def __init__(self, path=SPOOL_DIR):
        self.dir = path
        self.dir.mkdir(parents=True, exist_ok=True)
        self.log = self.dir / "queue.jsonl"
        self.offset_file = self.dir / "offset.txt"
        self.log.touch()

    def _offset(self):
        return int(self.offset_file.read_text()) if self.offset_file.exists() else 0

    def send(self, msg):
        with open(self.log, "a") as f:
            f.write(json.dumps(msg) + "\n")

    def poll(self, max_records=500):
        lines = self.log.read_text().splitlines()
        start = self._offset()
        batch = lines[start:start + max_records]
        self.offset_file.write_text(str(start + len(batch)))  # offset commit, kafka consumer group jaisa
        return [json.loads(x) for x in batch]

    def flush(self):
        pass


class KafkaQueue:
    name = "kafka"

    def __init__(self, server=KAFKA_SERVER, topic=KAFKA_TOPIC, group="skillgap-indexer"):
        from kafka import KafkaConsumer, KafkaProducer
        self.topic = topic
        self.producer = KafkaProducer(bootstrap_servers=server, api_version_auto_timeout_ms=2000,
                                      value_serializer=lambda v: json.dumps(v).encode())
        self.consumer = KafkaConsumer(topic, bootstrap_servers=server, group_id=group,
                                      auto_offset_reset="earliest", enable_auto_commit=True,
                                      value_deserializer=lambda b: json.loads(b.decode()))

    def send(self, msg):
        self.producer.send(self.topic, msg)

    def flush(self):
        self.producer.flush()

    def poll(self, max_records=500):
        polled = self.consumer.poll(timeout_ms=3000, max_records=max_records)
        return [rec.value for recs in polled.values() for rec in recs]


def get_queue(prefer_kafka=True):
    if prefer_kafka:
        try:
            return KafkaQueue()
        except Exception:
            pass
    return SpoolQueue()


def produce(queue, n, start_id, seed):
    new_jobs = generate_jobs(n, start_id=start_id, seed=seed)
    for rec in new_jobs.to_dict("records"):
        queue.send(rec)
    queue.flush()
    return n


def consume_batch(queue, indexes, warehouse, max_records=500):
    # takes new postings from the queue, (1) writes a part file to the warehouse, (2) adds them to the index incrementally
    msgs = queue.poll(max_records)
    if not msgs:
        return 0
    df = pd.DataFrame(msgs)
    append_jobs(df, warehouse)
    for rec in msgs:
        for idx in indexes:
            idx.add(rec)
    return len(msgs)
