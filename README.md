# Bluesky Buzz Monitor

A real-time Kafka pipeline that turns the Bluesky firehose into a live "buzz monitor" for fashion, beauty, web design, film/TV/streaming, YouTube, politics and DEI.

**Live dashboard: https://bluesky-buzz.streamlit.app/**

## The story

What is the internet talking about right now? The pipeline listens to new Bluesky posts, keeps the ones about seven topics, and shows how fast each topic is moving, how positive the conversation is, which places are being mentioned, and when a topic suddenly spikes. It also forecasts the next minute, 15 minutes and hour of activity for each topic.

## Data source

**Bluesky Jetstream** is a public WebSocket stream of everything posted on Bluesky. It needs no API key and never stops, so the pipeline keeps producing for as long as it runs. The producer keeps English posts that match a topic keyword list (`topics.py`) and sends each one to Kafka as a JSON event with 13 fields:

| Field | Meaning |
|---|---|
| `event_id` | unique id (`<author did>/<record key>`) |
| `ts` | when the post was created (UTC) |
| `author_did` | anonymous author id |
| `topic` | **category:** fashion, beauty_makeup, web_design, film_tv_streaming, youtube, politics, dei |
| `matched_keyword` | the keyword that matched |
| `lang` | post language |
| `text` | post text |
| `text_len` | **numeric:** characters in the post |
| `sentiment` | **numeric:** VADER compound score, -1 to 1 |
| `country`, `region` | place named in the text and its continent (empty if none) |
| `is_reply`, `has_media` | booleans |

Posts are public, and the dashboard shows only aggregates: no usernames or post text.

## Architecture

```mermaid
flowchart LR
    A[Bluesky Jetstream<br/>public WebSocket] --> B[producer.py<br/>filter + tag topic]
    B -->|key = topic| C[(Kafka topic<br/>bluesky-buzz-posts<br/>3 partitions)]
    C -->|group: db-writer| D[db_writer.py]
    C -->|group: buzz-processor| E[processor.py<br/>rolling stats, forecast,<br/>spike detection]
    D --> F[(Postgres<br/>posts)]
    E --> G[(Postgres<br/>topic_stats, topic_minute,<br/>forecasts, alerts)]
    E -->|alerts| H[(Kafka topic<br/>buzz-alerts)]
    F --> I[dashboard.py<br/>Streamlit, refreshes every 5s]
    G --> I
```

| Part | File | What it does |
|---|---|---|
| Producer | `producer.py` | filters the firehose, tags topic, sentiment and place, publishes to Kafka |
| Kafka | `docker-compose.yml` | single-node broker (KRaft) plus Kafka UI at `localhost:8080` |
| Database writer | `db_writer.py`, `schema.sql` | stores every event in the `posts` table, one column per field |
| Stream processor | `processor.py` | rolling 5-minute stats per topic, forecasts, spike alerts |
| Dashboard | `dashboard.py` | auto-refreshing Streamlit page with a pause button, all times in Eastern |

## Kafka design

- **Topic:** `bluesky-buzz-posts`, 3 partitions. A second topic, `buzz-alerts`, carries spike alerts.
- **Message key = `topic`.** All posts about one topic go to the same partition, in order, so the processor's rolling windows and per-minute counts for a topic are always computed by one consumer, even if the group is scaled out.
- **Consumer groups:** `db-writer` stores every event and `buzz-processor` computes the derived results. Each group has its own committed offsets, so both see every event. The writer commits offsets only after its rows are in the database.

## Derived results (stream processing)

`processor.py` consumes the same topic in its own group and writes four results to Postgres, which the dashboard reads:

- **Rolling window:** posts, average sentiment and average length per topic over the last 5 minutes.
- **Posts per minute** per topic.
- **Forecasts (bonus, sequential modeling):** an exponentially weighted moving average (EWMA) of posts per minute predicts the next minute. Slower EWMAs predict the average rate 15 and 60 minutes ahead. Each forecast is made before the minute happens, then compared with the actual count. The dashboard shows forecast vs actual, the model's mean absolute error, and the error of a naive "same as last value" baseline.
- **Spike alerts (bonus, anomaly detection):** a finished minute is flagged if it is at least 2 standard deviations above the previous 10 minutes, at least 1.5 times that average, and at least 5 posts. Alerts go to the `alerts` table and the `buzz-alerts` topic, and are suppressed for the first 5 minutes while the baseline fills.

**Sentiment** is VADER's compound score, a lexicon-based tool built for short social-media text. It is English-only, which matches the English-only filter.

**Geography:** Bluesky posts carry no author location, so `geo.py` looks for countries, nationalities and major cities in the post text. The map shows places *mentioned*, not where people live. Names that are also everyday words (Turkey, Georgia, Jordan) are left out, so some mentions are missed.

## Run it locally

Requires Docker Desktop and Python 3.10 to 3.13.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .venv\Scripts\activate
pip install -r requirements-pipeline.txt
cp .env.example .env             # Windows PowerShell: copy .env.example .env

docker compose up -d             # Kafka, Kafka UI, local Postgres
python run_pipeline.py           # producer + db-writer + processor
streamlit run dashboard.py       # in a second terminal
```

To check it works: Kafka UI at http://localhost:8080 shows the topic and both consumer groups, the terminal prints `[db-writer] stored N rows`, and "Total posts stored" on the dashboard keeps climbing. Stop with Ctrl+C, then `docker compose down` (add `-v` to wipe the data).

## Deployment

The dashboard is deployed on Streamlit Community Cloud and reads a hosted Postgres (Supabase, Session pooler connection). The pipeline runs separately and writes to that same database, so the public page is live only while the pipeline is running. The stored history stays visible when it is off.

To deploy your own copy: create a hosted Postgres, set `DATABASE_URL` in `.env` and run the pipeline, then create a Streamlit app from this repo with main file `dashboard.py` and add `DATABASE_URL` under Settings > Secrets (see `.streamlit/secrets.toml.example`).

## Outcome

The dashboard updates every 5 seconds while the pipeline runs. It shows total posts stored, per-minute activity, volume and average sentiment by topic, the most common matched keywords, the rolling-window table, forecast vs actual with the model's error against the naive baseline, a table of detected spikes, and a world map and continent chart of places mentioned.

<!-- Add a screenshot after running: ![Dashboard](images/dashboard.png) -->

## Discussion

- **Forecasting:** the EWMA is simple on purpose. It tracks short-term level well but cannot anticipate scheduled events or daily patterns, which would need days of history. The 15- and 60-minute views forecast an average rate, not individual minutes.
- **Spikes:** the rule uses a rolling baseline, so a topic that is naturally bursty can still trigger occasional alerts. The 1.5x and 5-post minimums reduce alerts on tiny counts, but a per-topic threshold would be better.
- **Data limits:** the sample is English posts that match keywords, so it under-represents other languages and posts that discuss a topic without the keyword. Sentiment is lexicon-based and can misread sarcasm. Only a small share of posts name a place.
- **Next steps:** a time-of-day baseline once there is enough history, per-topic alert thresholds, and multilingual keywords.

## Secrets

No keys are committed. `.env` and `.streamlit/secrets.toml` are in `.gitignore`; use `.env.example` as the template.
