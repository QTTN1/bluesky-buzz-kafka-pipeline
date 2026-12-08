"""Shared settings and helpers for the producer and consumers."""
import os
import time
from pathlib import Path

import psycopg2
from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
POSTS_TOPIC = os.getenv("POSTS_TOPIC", "bluesky-buzz-posts")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "buzz-alerts")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://pipeline:pipeline@localhost:5433/buzz")


# Quiet librdkafka's connection chatter (it retries noisily while the broker boots)
QUIET = {"log_level": 4, "log.connection.close": False}


def wait_for_kafka(timeout_s=120):
    """Block until the broker answers, so the scripts never race the Docker startup."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, **QUIET})
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            admin.list_topics(timeout=5)
            return admin
        except Exception:
            print("[kafka] waiting for the broker ...", flush=True)
            time.sleep(3)
    raise RuntimeError(f"Kafka not reachable at {BOOTSTRAP}. Is `docker compose up -d` running?")


def ensure_topics():
    """Create the topics if they do not exist yet (3 partitions, 1 replica)."""
    admin = wait_for_kafka()
    futures = admin.create_topics(
        [NewTopic(POSTS_TOPIC, num_partitions=3, replication_factor=1),
         NewTopic(ALERTS_TOPIC, num_partitions=1, replication_factor=1)]
    )
    for name, fut in futures.items():
        try:
            fut.result()
            print(f"[kafka] created topic {name}", flush=True)
        except Exception as exc:  # already exists is fine
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                print(f"[kafka] topic {name}: {exc}", flush=True)


def get_conn(retries=30):
    """Connect to Postgres, retrying while the database starts up."""
    for attempt in range(retries):
        try:
            return psycopg2.connect(DATABASE_URL)
        except psycopg2.OperationalError as exc:
            print(f"[db] waiting for database ({exc.__class__.__name__}) ...", flush=True)
            time.sleep(2)
    raise RuntimeError("could not connect to the database")


def ensure_schema():
    sql = (Path(__file__).parent / "schema.sql").read_text()
    conn = get_conn()
    with conn, conn.cursor() as cur:
        # the lock stops two scripts creating the tables at the same moment
        cur.execute("SELECT pg_advisory_xact_lock(727272)")
        cur.execute(sql)
    conn.close()
