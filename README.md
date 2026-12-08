# Bluesky Buzz Monitor: a real-time Kafka pipeline

**Live dashboard:** `<PASTE YOUR STREAMLIT URL HERE>`

## The story

What is the internet talking about right now? This pipeline listens to every new post on Bluesky,
keeps the ones about things I care about (fashion, beauty and makeup, web design, film/TV/streaming,
YouTube, politics and DEI), and turns them into a live "buzz monitor". It shows how fast each topic is moving,
how positive the conversation is, when a topic suddenly spikes (a finale airs, an awards show starts,
a political story breaks), and a forecast of what the next minute should look like.

## Data source

**Bluesky Jetstream** is a public WebSocket firehose of Bluesky activity. It needs no API key.
The producer subscribes to new posts (`app.bsky.feed.post`), keeps English posts that match a
topic keyword list (`topics.py`), and sends each one to Kafka. The stream never stops, so it keeps
producing for as long as the producer runs.

Each event has 13 fields:

| Field | Meaning |
|---|---|
| `event_id` | unique id (`<author did>/<record key>`) |
| `ts` | when the post was created (UTC) |
| `author_did` | anonymous author id |
| `topic` | **category**: fashion, beauty_makeup, web_design, film_tv_streaming, youtube, politics, dei |
| `matched_keyword` | the keyword that matched |
| `lang` | post language |
| `text` | post text |
| `text_len` | **numeric**: characters in the post |
| `sentiment` | **numeric**: VADER compound score from -1 to 1 |
| `country`, `region` | place named in the text and its continent (empty if none; see Geography below) |
| `is_reply`, `has_media` | booleans |

Privacy: posts are public, but the dashboard only shows aggregates. No usernames or post text appear on it.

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

## Kafka design

* **Topic:** `bluesky-buzz-posts` (named for the domain), 3 partitions. A second topic, `buzz-alerts`, carries spike alerts.
* **Message key = `topic`.** All posts about one topic land in the same partition, in order. The processor's rolling windows and per-minute counts for a topic are therefore always computed by a single consumer, even if the consumer group is scaled out.
* **Consumer groups:** `db-writer` stores every event; `buzz-processor` computes the derived results. Each group has its own committed offsets, so both see every event. The db-writer commits offsets only after its rows are in the database.

## What each part does

| Part | File | Result |
|---|---|---|
| 1. Source + producer | `producer.py` | filters the firehose and streams events to Kafka |
| 2. Kafka | `docker-compose.yml` | broker (KRaft mode), Kafka UI at `localhost:8080` |
| 3. Database | `db_writer.py`, `schema.sql` | `posts` table with one column per field; row count grows while the producer runs |
| 4. Stream processing | `processor.py` | rolling 5-minute stats per topic, posts per minute, forecasts, alerts |
| 5. Dashboard | `dashboard.py` | auto-refresh every 5 s (with a pause button), 5 summary numbers, 8 charts, plus the derived tables |

### Geography: places mentioned

Bluesky posts carry no location, so the dashboard cannot say where authors live. `geo.py` instead looks for countries, nationalities and major cities in the post text and maps each to a country and continent. The Geography section shows a world map with one bubble per country mentioned (size = posts, colour = the topic that mentions it most), a continent chart, and the share of posts that name no place. The map outline loads from a public CDN (`vega-datasets`), so viewers need internet access. Names that double as everyday words (Turkey, Georgia, Jordan) are left out, so some mentions are missed.

### Sentiment

Each post gets a VADER compound score (-1 to 1), a lexicon-based tool built for short social-media text that handles negation, intensity words, capital letters and emoji. It is English-only, and the producer keeps English posts only.

### Bonus: sequential modeling (prediction and anomaly detection)

Both run inside `processor.py` on the live stream.

* **Prediction.** For each topic, an exponentially weighted moving average (EWMA, alpha 0.3) of posts per minute forecasts the next minute. Slower EWMAs (alpha 0.10 and 0.05) forecast the average rate 15 and 60 minutes ahead; the dashboard has a horizon selector. Day and week horizons would need days of history to learn daily and weekly patterns, so they are out of scope. The forecast for a minute is made *before* that minute happens, then compared with the actual count. The dashboard shows forecast vs actual, the model's mean absolute error, and the error of a naive "same as last minute" baseline for comparison.
* **Anomaly detection.** When a minute finishes, its count is compared with the previous 10 minutes. If it is at least 2 standard deviations above that baseline, at least 1.5 times that baseline, and at least 5 posts, a buzz-spike alert is written to the `alerts` table and to the `buzz-alerts` Kafka topic. Alerts are suppressed for the first 5 minutes of data while the baseline fills up.
* **Discussion:** `<FILL IN AFTER RUNNING: did the EWMA beat the naive baseline? which topics spiked and what was happening? how many false alarms? what would you change, e.g. a seasonal model or a threshold per topic?>`

## Run it locally

Requirements: Docker Desktop, Python 3.10 to 3.13.

```powershell
# 1. Python environment (Git Bash: `source .venv/Scripts/activate`)
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements-pipeline.txt

# 2. Configuration (Git Bash / macOS / Linux: use `cp .env.example .env`;
#    the defaults also work if you skip this step)
copy .env.example .env

# 3. Start Kafka, Kafka UI and Postgres
docker compose up -d

# 4. Start the pipeline (producer + db-writer + processor) with one command
python run_pipeline.py

# 5. In a second terminal: start the dashboard
streamlit run dashboard.py
```

How to check it works:

* Kafka UI at http://localhost:8080 shows the `bluesky-buzz-posts` topic with messages and the two consumer groups.
* The terminal prints `[db-writer] stored N rows` every few seconds.
* The dashboard's "Total posts stored" keeps climbing without a reload.
* Stop everything with Ctrl+C, then `docker compose down` (add `-v` to wipe the data).

## Deploy the dashboard (public URL)

The dashboard only reads Postgres, so it needs a database that is reachable from the internet.

1. Create a free hosted Postgres (for example a Supabase project) and copy its connection string.
2. Put it in `.env` as `DATABASE_URL`, then run the pipeline as in step 4 above. It creates the tables on startup.
3. Push this repo to GitHub. On https://share.streamlit.io create a new app from the repo with main file `dashboard.py`.
4. In the app's *Settings > Secrets*, add `DATABASE_URL = "..."` (see `.streamlit/secrets.toml.example`).
5. Paste the app URL at the top of this README.

The public dashboard is only *live* while the pipeline is running somewhere. Keep `run_pipeline.py` running on my machine during the demo and grading. The stored history stays visible when it is off.

Note: at the default cap of 25 events per second, the database grows quickly. Stop the pipeline when you are done, or lower `MAX_EVENTS_PER_SEC`.

## Outcome

`<FILL IN AFTER RUNNING: screenshot of the dashboard, number of posts collected, busiest topic, an example spike alert, forecast error vs baseline.>`

## Secrets

No keys are committed. `.env` and `.streamlit/secrets.toml` are in `.gitignore`; use `.env.example` as the template.
