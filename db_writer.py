"""Consumer group `db-writer`: copies every event from Kafka into the posts table."""
import json
import time

import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer

from common import BOOTSTRAP, POSTS_TOPIC, QUIET, ensure_schema, ensure_topics, get_conn

COLUMNS = ["event_id", "ts", "author_did", "topic", "matched_keyword", "lang",
           "text", "text_len", "sentiment", "is_reply", "has_media", "country", "region"]
INSERT = (f"INSERT INTO posts ({', '.join(COLUMNS)}) VALUES %s "
          "ON CONFLICT (event_id) DO NOTHING")


def main():
    ensure_topics()
    ensure_schema()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "db-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,   # commit only after the rows are in the database
        **QUIET,
    })
    consumer.subscribe([POSTS_TOPIC])
    conn = get_conn()
    batch, last_flush, total = [], time.time(), 0
    print("[db-writer] started, group=db-writer", flush=True)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    print(f"[db-writer] kafka error: {msg.error()}", flush=True)
                else:
                    event = json.loads(msg.value())
                    batch.append(tuple(event[c] for c in COLUMNS))
            if batch and (len(batch) >= 100 or time.time() - last_flush >= 2):
                try:
                    with conn.cursor() as cur:
                        execute_values(cur, INSERT, batch)
                    conn.commit()
                    consumer.commit(asynchronous=False)
                    total += len(batch)
                    print(f"[db-writer] stored {len(batch)} rows (total {total})", flush=True)
                    batch = []
                except psycopg2.Error as exc:
                    print(f"[db-writer] database error, reconnecting: {exc}", flush=True)
                    conn = get_conn()
                last_flush = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
