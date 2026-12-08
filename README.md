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

The dashboard updates every 5 seconds while the pipeline runs (screenshots below were taken with it paused). In the snapshot shown, the pipeline had collected **8,026 posts**, with **Politics** the busiest topic and average sentiment of **+0.09** over the last 5 minutes. It flagged **29 buzz spikes** in the last 24 hours.

![Dashboard overview](images/dashboard-overview.png)

**Activity.** Politics, YouTube and Film & TV carry most of the volume (roughly 15 to 25 posts a minute each), while Fashion, Beauty & makeup, Web design and DEI stay in the low single digits. "youtube" was the most common matched keyword in the last 15 minutes, followed by "movie", "president" and "congress".

![Topic activity](images/activity.png)

![Sentiment and keywords](images/sentiment-keywords.png)

**Stream processing.** In the 5-minute rolling window, Politics had 93 posts (sentiment -0.06), YouTube 87 (+0.07) and Film & TV 79 (+0.23). Beauty & makeup was the most positive topic (+0.38). Web design and Politics were the only slightly negative ones.

![Rolling window](images/stream-processing.png)

**Forecasts and spikes.** The forecast chart compares predicted and actual posts per minute with a 1-, 15- or 60-minute horizon. For Beauty & makeup at the 1-minute horizon, the model's error was 2.27 posts per minute against 2.95 for simply repeating the previous minute. At the 15-minute horizon, it was 0.83 for both. Example spikes in the table include DEI at 22:38 with 5 posts against a normal 0.7, YouTube at 22:30 with 29 posts against a normal 14.6, and Web design at 22:00 with 8 posts against a normal 1.2.

![Forecast, 1-minute horizon](images/forecast-1min.png)

![Forecast, 15-minute horizon](images/forecast-spikes.png)

**Geography.** In the last hour, 356 of 3,450 posts (10%) named a country or city. Most mentions were in North America, then Europe and Asia, and Politics dominates the map.

![Places mentioned](images/geography.png)

## Discussion

- **Forecasting:** the EWMA is simple on purpose. It tracks short-term level well but cannot anticipate scheduled events or daily patterns, which would need days of history. In the Beauty & makeup example it beat the "repeat the previous minute" guess at 1 minute (2.27 vs 2.95). At the 15-minute horizon it only tied it (0.83 vs 0.83), because longer horizons mostly extend the current level.
- **Spikes:** the rule uses a rolling baseline, so small topics can trigger alerts on a handful of posts (Web design above flagged at 8 posts). The minimums of 1.5x the baseline and 5 posts reduce this, but a per-topic threshold would be better. The pipeline cannot tell why a topic spiked, only that it did.
- **Data limits:** the sample is English posts that match keywords, so it under-represents other languages and posts that discuss a topic without the keyword. Sentiment is lexicon-based and can misread sarcasm. Only about one post in ten names a place, and it is where the post is about, not where the author is.
- **Next steps:** a time-of-day baseline once there is enough history, per-topic alert thresholds, and multilingual keywords.

## Secrets

No keys are committed. `.env` and `.streamlit/secrets.toml` are in `.gitignore`; use `.env.example` as the template.
