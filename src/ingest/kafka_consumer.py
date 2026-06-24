"""Simple Kafka consumer that writes raw messages to files.

Usage:
  python src/ingest/kafka_consumer.py --bootstrap localhost:9092 --topic transactions_raw --raw-dir data/raw
"""
import os
import argparse
import json
import uuid
from datetime import datetime
from kafka import KafkaConsumer


def consume(bootstrap, topic, raw_dir):
    os.makedirs(raw_dir, exist_ok=True)
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        consumer_timeout_ms=1000,
    )

    print(f"Listening to {topic} @ {bootstrap}...\nWriting to {raw_dir}")
    for msg in consumer:
        payload = None
        try:
            payload = msg.value.decode('utf-8')
            # validate JSON if possible
            obj = json.loads(payload)
        except Exception:
            obj = {"raw": payload}

        filename = os.path.join(raw_dir, f"{topic}--{datetime.utcnow().strftime('%Y%m%dT%H%M%S')}--{uuid.uuid4().hex}.jsonl")
        with open(filename, 'a', encoding='utf-8') as f:
            f.write(json.dumps(obj, default=str) + "\n")


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--bootstrap', required=True)
    p.add_argument('--topic', required=True)
    p.add_argument('--raw-dir', default='data/raw')
    args = p.parse_args()
    consume(args.bootstrap, args.topic, args.raw_dir)
