"""Stream processor (consumer group `buzz-processor`).

For every event it updates, per topic:
  * a rolling 5-minute window            -> topic_stats  (posts, avg sentiment, avg length)
  * posts-per-minute totals              -> topic_minute
When a minute is complete it also:
  * BONUS (sequential model) forecasts that minute with an EWMA made from the
    *previous* minutes only, stores forecast vs actual -> forecasts, and keeps
    the next-minute forecast in topic_stats
  * BONUS (anomaly detection) flags a buzz spike when the count is far above the
    recent baseline -> alerts table + `buzz-alerts` Kafka topic
"""
import json
import math
import os
import time
from collections import defaultdict, deque
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, Producer

from common import ALERTS_TOPIC, BOOTSTRAP, POSTS_TOPIC, QUIET, ensure_schema, ensure_topics, get_conn

WINDOW = 300                                   # seconds in the rolling window
FLUSH_EVERY = 5                                # seconds between database writes
BASELINE_MINUTES = 10                          # minutes used as the "normal" level
ALERT_Z = float(os.getenv("ALERT_Z", "2.0"))
ALERT_MIN_COUNT = int(os.getenv("ALERT_MIN_COUNT", "5"))
ALERT_RATIO = float(os.getenv("ALERT_RATIO", "1.5"))     # also at least this multiple of the normal level
ALPHA = float(os.getenv("EWMA_ALPHA", "0.3"))  # forecast smoothing
HORIZONS = {15: 0.10, 60: 0.05}                # forecast horizon (min) -> EWMA smoothing
WARMUP = 300                                   # seconds of data before alerts are allowed


def to_dt(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def main():
    ensure_topics()
    ensure_schema()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "buzz-processor",
        "auto.offset.reset": "latest",
        **QUIET,
    })
    consumer.subscribe([POSTS_TOPIC])
    alert_producer = Producer({"bootstrap.servers": BOOTSTRAP, **QUIET})
    conn = get_conn()
    with conn, conn.cursor() as cur:   # the rolling windows start empty, so drop rows left by an earlier run
        cur.execute("DELETE FROM topic_stats")

    windows = defaultdict(deque)               # topic -> deque[(ts, sentiment, len)]
    totals = defaultdict(dict)                 # topic -> {minute_epoch: count}
    deltas = {}                                # (minute_epoch, topic) -> [count, sentiment_sum]
    next_eval = {}                             # topic -> next minute to evaluate
    ewma = {}                                  # topic -> current forecast for the next minute
    first_ts, watermark = None, 0.0
    levels = {h: {} for h in HORIZONS}          # horizon -> topic -> slow EWMA level
    level_hist = defaultdict(dict)             # (horizon, topic) -> {minute: level after that minute}
    pending_forecasts, pending_alerts, pending_horizons = [], [], []
    last_flush = time.time()
    print("[processor] started, group=buzz-processor", flush=True)

    def evaluate_completed_minutes():
        """Forecast + spike check for every minute that has fully passed."""
        cur_min = int(watermark // 60 * 60)
        for topic, counts in totals.items():
            if topic not in next_eval:
                continue
            m = next_eval[topic]
            while m < cur_min:
                actual = counts.get(m, 0)
                forecast = ewma.get(topic, float(actual))
                pending_forecasts.append((to_dt(m), topic, forecast, actual))
                ewma[topic] = ALPHA * actual + (1 - ALPHA) * forecast

                # longer horizons: the level seen h minutes ago is the forecast for the average rate
                # over the h minutes since; compare it with what actually happened
                for h, alpha_h in HORIZONS.items():
                    prev = levels[h].get(topic, float(actual))
                    level = alpha_h * actual + (1 - alpha_h) * prev
                    levels[h][topic] = level
                    hist = level_hist[(h, topic)]
                    hist[m] = level
                    base = hist.get(m - 60 * h)
                    if base is not None:
                        window = [counts.get(m - 60 * i, 0) for i in range(h)]
                        pending_horizons.append((to_dt(m), topic, h, base, sum(window) / h))
                    for old in [k for k in hist if k < m - 60 * (h + 2)]:
                        del hist[old]

                history = [counts.get(m - 60 * i, 0) for i in range(1, BASELINE_MINUTES + 1)]
                mean = sum(history) / len(history)
                std = math.sqrt(sum((h - mean) ** 2 for h in history) / len(history))
                z = (actual - mean) / max(std, 1.0)
                warmed_up = first_ts is not None and watermark - first_ts >= WARMUP
                if (warmed_up and actual >= ALERT_MIN_COUNT and z >= ALERT_Z
                        and actual >= ALERT_RATIO * mean):
                    pending_alerts.append((topic, to_dt(m), actual, mean, std, z))
                m += 60
            next_eval[topic] = m
            for old in [k for k in counts if k < cur_min - 3600]:
                del counts[old]

    def flush():
        nonlocal conn, pending_forecasts, pending_alerts, pending_horizons, deltas
        evaluate_completed_minutes()
        stats = []
        for topic, dq in windows.items():
            while dq and dq[0][0] < watermark - WINDOW:
                dq.popleft()
            n = len(dq)
            stats.append((
                topic, n,
                sum(x[1] for x in dq) / n if n else 0.0,
                sum(x[2] for x in dq) / n if n else 0.0,
                ewma.get(topic),
            ))
        try:
            with conn.cursor() as cur:
                if stats:
                    execute_values(cur, """
                        INSERT INTO topic_stats (topic, posts_5m, avg_sentiment_5m, avg_len_5m,
                                                 next_min_forecast, updated_at)
                        VALUES %s
                        ON CONFLICT (topic) DO UPDATE SET
                          posts_5m = EXCLUDED.posts_5m,
                          avg_sentiment_5m = EXCLUDED.avg_sentiment_5m,
                          avg_len_5m = EXCLUDED.avg_len_5m,
                          next_min_forecast = EXCLUDED.next_min_forecast,
                          updated_at = EXCLUDED.updated_at""",
                        stats, template="(%s,%s,%s,%s,%s,now())")
                if deltas:
                    execute_values(cur, """
                        INSERT INTO topic_minute (minute, topic, post_count, sentiment_sum)
                        VALUES %s
                        ON CONFLICT (minute, topic) DO UPDATE SET
                          post_count = topic_minute.post_count + EXCLUDED.post_count,
                          sentiment_sum = topic_minute.sentiment_sum + EXCLUDED.sentiment_sum""",
                        [(to_dt(m), t, c, s) for (m, t), (c, s) in deltas.items()])
                if pending_forecasts:
                    execute_values(cur, """
                        INSERT INTO forecasts (minute, topic, forecast, actual) VALUES %s
                        ON CONFLICT (minute, topic) DO NOTHING""", pending_forecasts)
                if pending_horizons:
                    execute_values(cur, """
                        INSERT INTO forecast_horizons (minute, topic, horizon_min, forecast, actual)
                        VALUES %s ON CONFLICT (minute, topic, horizon_min) DO NOTHING""", pending_horizons)
                if pending_alerts:
                    execute_values(cur, """
                        INSERT INTO alerts (topic, minute, post_count, baseline_mean,
                                            baseline_std, z_score) VALUES %s
                        ON CONFLICT (topic, minute) DO NOTHING""", pending_alerts)
            conn.commit()
        except psycopg2.Error as exc:
            print(f"[processor] database error, reconnecting: {exc}", flush=True)
            conn = get_conn()
            return  # keep the buffers and retry on the next flush
        for topic, minute, count, mean, std, z in pending_alerts:
            alert_producer.produce(ALERTS_TOPIC, key=topic, value=json.dumps({
                "topic": topic, "minute": minute.isoformat(), "post_count": count,
                "baseline_mean": round(mean, 2), "z_score": round(z, 2)}))
            print(f"[processor] ALERT {topic}: {count} posts/min (baseline {mean:.1f}, z={z:.1f})", flush=True)
        alert_producer.poll(0)
        deltas, pending_forecasts, pending_alerts, pending_horizons = {}, [], [], []

    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                ev = json.loads(msg.value())
                ts = datetime.fromisoformat(ev["ts"]).timestamp()
                topic = ev["topic"]
                watermark = max(watermark, ts)
                first_ts = ts if first_ts is None else min(first_ts, ts)
                windows[topic].append((ts, ev["sentiment"], ev["text_len"]))
                minute = int(ts // 60 * 60)
                totals[topic][minute] = totals[topic].get(minute, 0) + 1
                d = deltas.setdefault((minute, topic), [0, 0.0])
                d[0] += 1
                d[1] += ev["sentiment"]
                if topic not in next_eval:
                    next_eval[topic] = minute + 60   # skip the partial first minute
            elif msg is not None and msg.error():
                print(f"[processor] kafka error: {msg.error()}", flush=True)
            if time.time() - last_flush >= FLUSH_EVERY:
                flush()
                last_flush = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
