-- Raw events: one row per matched Bluesky post (written by db_writer.py)
CREATE TABLE IF NOT EXISTS posts (
    event_id        TEXT PRIMARY KEY,          -- <author_did>/<record key>
    ts              TIMESTAMPTZ NOT NULL,      -- when the post was created
    author_did      TEXT,
    topic           TEXT NOT NULL,             -- category field
    matched_keyword TEXT,
    lang            TEXT,
    text            TEXT,
    text_len        INTEGER,                   -- numeric field
    sentiment       REAL,                      -- numeric field, -1..1
    is_reply        BOOLEAN,
    has_media       BOOLEAN,
    country         TEXT,                      -- place mentioned in the text (NULL if none)
    region          TEXT,                      -- continent of that place
    ingested_at     TIMESTAMPTZ DEFAULT now()
);
ALTER TABLE posts ADD COLUMN IF NOT EXISTS country TEXT;
ALTER TABLE posts ADD COLUMN IF NOT EXISTS region TEXT;
CREATE INDEX IF NOT EXISTS idx_posts_ts ON posts (ts);

-- Derived result 1: rolling 5-minute stats per topic (written by processor.py)
CREATE TABLE IF NOT EXISTS topic_stats (
    topic            TEXT PRIMARY KEY,
    posts_5m         INTEGER,
    avg_sentiment_5m REAL,
    avg_len_5m       REAL,
    next_min_forecast REAL,                 -- bonus: EWMA forecast of next minute's posts
    updated_at       TIMESTAMPTZ
);

-- Derived result 2: posts per minute per topic (written by processor.py)
CREATE TABLE IF NOT EXISTS topic_minute (
    minute        TIMESTAMPTZ NOT NULL,
    topic         TEXT NOT NULL,
    post_count    INTEGER NOT NULL,
    sentiment_sum REAL NOT NULL,
    PRIMARY KEY (minute, topic)
);

-- Derived result 3: buzz-spike alerts (also sent to the buzz-alerts topic)
CREATE TABLE IF NOT EXISTS alerts (
    id            SERIAL PRIMARY KEY,
    topic         TEXT NOT NULL,
    minute        TIMESTAMPTZ NOT NULL,
    post_count    INTEGER,
    baseline_mean REAL,
    baseline_std  REAL,
    z_score       REAL,
    created_at    TIMESTAMPTZ DEFAULT now(),
    UNIQUE (topic, minute)
);

-- Bonus (sequential modeling): forecast vs actual posts per minute per topic
CREATE TABLE IF NOT EXISTS forecasts (
    minute   TIMESTAMPTZ NOT NULL,
    topic    TEXT NOT NULL,
    forecast REAL NOT NULL,   -- predicted before the minute happened
    actual   INTEGER NOT NULL,
    PRIMARY KEY (minute, topic)
);

-- Bonus: longer-horizon forecasts. forecast = expected posts/min over the h minutes ending at `minute`,
-- made h minutes earlier; actual = the real average posts/min over those h minutes.
CREATE TABLE IF NOT EXISTS forecast_horizons (
    minute      TIMESTAMPTZ NOT NULL,
    topic       TEXT NOT NULL,
    horizon_min INTEGER NOT NULL,
    forecast    REAL NOT NULL,
    actual      REAL NOT NULL,
    PRIMARY KEY (minute, topic, horizon_min)
);
