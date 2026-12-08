"""Reads Bluesky's public Jetstream firehose, keeps posts that match our topics,
and writes each one to Kafka (key = topic)."""
import asyncio
import json
import os
from datetime import datetime, timezone
import time

import websockets
from confluent_kafka import Producer

from common import BOOTSTRAP, POSTS_TOPIC, QUIET, ensure_topics
from geo import find_place
from topics import classify, sentiment

JETSTREAM_URL = os.getenv(
    "JETSTREAM_URL",
    "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post",
)
LANG = os.getenv("POST_LANG", "en")            # empty string = all languages
MAX_EPS = float(os.getenv("MAX_EVENTS_PER_SEC", "25"))  # safety cap


def delivery_report(err, msg):
    if err is not None:
        print(f"[producer] delivery failed: {err}", flush=True)


def build_event(msg):
    """Turn a raw Jetstream message into our event dict, or None to skip it."""
    if msg.get("kind") != "commit":
        return None
    commit = msg.get("commit", {})
    if commit.get("operation") != "create" or commit.get("collection") != "app.bsky.feed.post":
        return None
    record = commit.get("record") or {}
    text = record.get("text", "")
    if LANG and LANG not in (record.get("langs") or []):
        return None
    hit = classify(text)
    if hit is None:
        return None
    topic, keyword = hit
    did = msg["did"]
    country, region = find_place(text)
    return {
        "event_id": f"{did}/{commit.get('rkey')}",
        "ts": datetime.fromtimestamp(msg["time_us"] / 1e6, tz=timezone.utc).isoformat(),
        "author_did": did,
        "topic": topic,
        "matched_keyword": keyword,
        "lang": (record.get("langs") or [""])[0],
        "text": text,
        "text_len": len(text),
        "sentiment": round(sentiment(text), 3),
        "is_reply": "reply" in record,
        "has_media": "embed" in record,
        "country": country,
        "region": region,
    }


async def run():
    ensure_topics()
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50, **QUIET})
    min_gap = 1.0 / MAX_EPS
    last_sent = 0.0
    sent = 0
    print(f"[producer] connecting to {JETSTREAM_URL}", flush=True)
    # iterating over connect() reconnects automatically if the socket drops
    async for ws in websockets.connect(JETSTREAM_URL, max_size=2**22, ping_interval=20):
        print("[producer] connected, streaming", flush=True)
        try:
            async for raw in ws:
                event = build_event(json.loads(raw))
                if event is None:
                    continue
                now = time.monotonic()
                if now - last_sent < min_gap:
                    continue
                last_sent = now
                while True:
                    try:
                        producer.produce(
                            POSTS_TOPIC,
                            key=event["topic"],
                            value=json.dumps(event),
                            on_delivery=delivery_report,
                        )
                        break
                    except BufferError:
                        producer.poll(0.2)
                producer.poll(0)
                sent += 1
                if sent % 50 == 0:
                    print(f"[producer] sent {sent} events (latest topic: {event['topic']})", flush=True)
        except websockets.ConnectionClosed:
            print("[producer] connection closed, reconnecting ...", flush=True)
            continue


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("[producer] stopped", flush=True)
