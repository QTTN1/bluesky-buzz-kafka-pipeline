"""Bluesky Buzz Monitor: a Streamlit dashboard that reads Postgres only.

The page refreshes itself every 5 seconds. A pause button, fixed to the top bar,
stops the refresh so the numbers can be read.
"""
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

from geo import COORDS

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

st.set_page_config(page_title="Bluesky Buzz Monitor", layout="wide", initial_sidebar_state="collapsed")

# ----------------------------------------------------------------------------
# Look and feel
# ----------------------------------------------------------------------------
WORLD_TOPOJSON = "https://cdn.jsdelivr.net/npm/vega-datasets@v1.29.0/data/world-110m.json"
TZ = ZoneInfo("America/New_York")        # everything on the page is shown in US Eastern time
ACCENT = "#e8793b"
INK = "#e8e6e1"
MUTED = "#8b8b92"
GRID = "#222226"

TOPICS = {  # key: (display name, colour)
    "fashion": ("Fashion", "#d9b26f"),
    "beauty_makeup": ("Beauty & makeup", "#d98aa6"),
    "web_design": ("Web design", "#7fa8d6"),
    "film_tv_streaming": ("Film & TV", "#e8793b"),
    "youtube": ("YouTube", "#b79cdb"),
    "politics": ("Politics", "#7fc4a8"),
    "dei": ("DEI", "#c9c9cf"),
}


KNOWN = "(" + ", ".join(f"'{t}'" for t in TOPICS) + ")"   # only these topics are ever shown


def tz_name():
    return datetime.now(TZ).strftime("%Z")   # EST in winter, EDT in summer


def to_et(series):
    """UTC timestamps -> Eastern wall-clock time, with no offset so the chart shows it as written."""
    return pd.to_datetime(series, utc=True).dt.tz_convert(TZ).dt.tz_localize(None)


def label(topic):
    return TOPICS.get(topic, (topic.replace("_", " ").title(), "#6e6e76"))[0]


def color_scale(topics):
    names = [label(t) for t in topics]
    colors = [TOPICS.get(t, ("", "#6e6e76"))[1] for t in topics]
    return alt.Scale(domain=names, range=colors)


CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600&family=Playfair+Display:wght@400;500;600&display=swap');

html, body, [class*="css"], .stApp {{ font-family: 'Inter', sans-serif; }}
.stApp {{ background: #0b0b0c; }}
header[data-testid="stHeader"], footer, #MainMenu, [data-testid="stToolbar"] {{ display: none !important; }}
.block-container {{ max-width: 1180px; padding-top: 6.5rem; padding-bottom: 4rem; }}

/* fixed top bar */
.topbar {{
  position: fixed; top: 0; left: 0; right: 0; height: 60px; z-index: 1000000;
  display: flex; align-items: center; justify-content: space-between;
  padding: 0 32px; background: rgba(11,11,12,.88); backdrop-filter: blur(14px);
  border-bottom: 1px solid #1f1f23;
}}
.brand {{ font-family: 'Playfair Display', serif; font-size: 1.25rem; letter-spacing: .01em; color: {INK}; }}
.brand span {{ color: {ACCENT}; font-style: italic; }}
.status {{ display: flex; align-items: center; gap: 8px; font-size: .72rem; letter-spacing: .16em;
  text-transform: uppercase; color: {MUTED}; margin-right: 150px; }}
.dot {{ width: 7px; height: 7px; border-radius: 50%; background: #5a5a60; display: inline-block; }}
.dot.live {{ background: #5fd08a; box-shadow: 0 0 0 0 rgba(95,208,138,.6); animation: pulse 2s infinite; }}
@keyframes pulse {{ 70% {{ box-shadow: 0 0 0 8px rgba(95,208,138,0); }} 100% {{ box-shadow: 0 0 0 0 rgba(95,208,138,0); }} }}

/* pause button: fixed in the bar, stays while scrolling */
.st-key-pause_btn {{ position: fixed; top: 13px; right: 28px; z-index: 1000001; width: auto !important; }}
.st-key-pause_btn button {{
  background: transparent; color: {INK}; border: 1px solid #3a3a40; border-radius: 999px;
  min-height: 0; padding: .32rem 1.15rem; font-size: .72rem; letter-spacing: .14em; text-transform: uppercase;
}}
.st-key-pause_btn button:hover {{ border-color: {ACCENT}; color: {ACCENT}; background: transparent; }}

/* hero */
.hero {{ padding: 1.5rem 0 2.2rem; border-bottom: 1px solid #1f1f23; margin-bottom: 2rem; }}
.eyebrow {{ font-size: .72rem; letter-spacing: .2em; text-transform: uppercase; color: {ACCENT}; margin-bottom: 1rem; }}
.hero h1 {{ font-family: 'Playfair Display', serif; font-weight: 500; font-size: 3.4rem; line-height: 1.08;
  letter-spacing: -.01em; margin: 0 0 1.1rem; color: {INK}; max-width: 780px; padding: 0; }}
.hero p {{ color: {MUTED}; font-size: 1rem; line-height: 1.7; max-width: 640px; margin: 0; font-weight: 300; }}

/* KPI strip */
.kpis {{ display: grid; grid-template-columns: repeat(5, 1fr); border-top: 1px solid #26262a;
  border-bottom: 1px solid #26262a; margin: 0 0 3rem; }}
.kpi {{ padding: 1.4rem 1.2rem 1.4rem 0; border-right: 1px solid #1f1f23; }}
.kpi + .kpi {{ padding-left: 1.4rem; }}
.kpi:last-child {{ border-right: none; }}
.kpi-l {{ font-size: .68rem; letter-spacing: .16em; text-transform: uppercase; color: {MUTED}; margin-bottom: .7rem; }}
.kpi-v {{ font-family: 'Playfair Display', serif; font-size: 2.3rem; line-height: 1.1; color: {INK}; }}

/* sections and panels */
.sec {{ margin: 3.2rem 0 1.4rem; }}
.sec .n {{ font-size: .72rem; letter-spacing: .2em; color: {ACCENT}; text-transform: uppercase; }}
.sec h2 {{ font-family: 'Playfair Display', serif; font-weight: 500; font-size: 2rem; margin: .35rem 0 .4rem; padding: 0; color: {INK}; }}
.sec p {{ color: {MUTED}; font-size: .92rem; margin: 0; max-width: 620px; font-weight: 300; line-height: 1.6; }}
[data-testid="stVerticalBlockBorderWrapper"] {{
  border: 1px solid #222226 !important; border-radius: 16px; background: #111113; padding: .6rem .8rem .4rem;
}}
.panel-t {{ font-size: .72rem; letter-spacing: .16em; text-transform: uppercase; color: {MUTED}; margin: .5rem 0 .2rem; }}
.updated {{ text-align: right; font-size: .72rem; letter-spacing: .12em; text-transform: uppercase; color: #5f5f66; margin: -1.2rem 0 1rem; }}
.foot {{ margin-top: 4rem; padding-top: 1.6rem; border-top: 1px solid #1f1f23; color: #66666d; font-size: .8rem; line-height: 1.7; max-width: 760px; }}

[data-testid="stSelectbox"] label {{ font-size: .72rem; letter-spacing: .14em; text-transform: uppercase; color: {MUTED}; }}
[data-testid="stDataFrame"] {{ border-radius: 12px; overflow: hidden; }}
@media (max-width: 800px) {{
  .hero h1 {{ font-size: 2.3rem; }} .kpis {{ grid-template-columns: repeat(2, 1fr); }}
  .status {{ display: none; }} .topbar {{ padding: 0 16px; }}
}}
</style>
"""


def style(chart, height=260):
    return (
        chart.properties(height=height, background="transparent")
        .configure_view(stroke=None)
        .configure_axis(labelColor=MUTED, titleColor=MUTED, gridColor=GRID, domainColor=GRID,
                        tickColor=GRID, labelFontSize=11, titleFontSize=11, labelFont="Inter", titleFont="Inter")
        .configure_legend(labelColor=MUTED, titleColor=MUTED, orient="bottom", labelFontSize=11,
                          symbolType="circle", labelFont="Inter", columns=4)
    )


def show(chart):
    st.altair_chart(chart, theme=None)


def panel_title(text):
    st.markdown(f'<div class="panel-t">{text}</div>', unsafe_allow_html=True)


def section(num, title, blurb):
    st.markdown(f'<div class="sec"><div class="n">{num}</div><h2>{title}</h2><p>{blurb}</p></div>',
                unsafe_allow_html=True)


def kpi_strip(items):
    cells = "".join(f'<div class="kpi"><div class="kpi-l">{l}</div><div class="kpi-v">{v}</div></div>'
                    for l, v in items)
    st.markdown(f'<div class="kpis">{cells}</div>', unsafe_allow_html=True)


# ----------------------------------------------------------------------------
# Data access
# ----------------------------------------------------------------------------
def db_url():
    try:
        return st.secrets["DATABASE_URL"]
    except Exception:
        return os.getenv("DATABASE_URL", "postgresql://pipeline:pipeline@localhost:5433/buzz")


def query(sql):
    conn = psycopg2.connect(db_url())
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [c[0] for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


# ----------------------------------------------------------------------------
# Page
# ----------------------------------------------------------------------------
if "live" not in st.session_state:
    st.session_state.live = True


def toggle_live():
    st.session_state.live = not st.session_state.live


st.markdown(CSS, unsafe_allow_html=True)
live_on = st.session_state.live
st.markdown(
    f'<div class="topbar"><div class="brand">Bluesky <span>Buzz</span></div>'
    f'<div class="status"><span class="dot {"live" if live_on else ""}"></span>'
    f'{"Live" if live_on else "Paused"}</div></div>',
    unsafe_allow_html=True,
)
st.button("Pause" if live_on else "Resume", key="pause_btn", on_click=toggle_live)

st.markdown(
    '<div class="hero"><div class="eyebrow">Real-time · Kafka · Bluesky</div>'
    '<h1>What the internet is talking about, right now.</h1>'
    '<p>A live read on fashion, beauty, web design, film and TV, YouTube, politics and DEI, '
    'built from public Bluesky posts as they are written. Only aggregates are shown: '
    'no usernames and no post text.</p></div>',
    unsafe_allow_html=True,
)


def render():
    try:
        total = query("SELECT count(*) AS n FROM posts").iloc[0, 0]
        last_min = query("SELECT count(*) AS n FROM posts WHERE ts > now() - interval '1 minute'").iloc[0, 0]
        stats = query(f"SELECT * FROM topic_stats WHERE topic IN {KNOWN} ORDER BY posts_5m DESC")
        alerts_24h = query("SELECT count(*) AS n FROM alerts WHERE created_at > now() - interval '24 hours'").iloc[0, 0]
        per_min = query(f"SELECT minute, topic, post_count FROM topic_minute "
                        f"WHERE topic IN {KNOWN} AND minute > now() - interval '30 minutes' ORDER BY minute")
        keywords = query(f"SELECT matched_keyword, count(*) AS posts FROM posts "
                         f"WHERE topic IN {KNOWN} AND ts > now() - interval '15 minutes' "
                         f"GROUP BY 1 ORDER BY 2 DESC LIMIT 10")
        recent_alerts = query("SELECT created_at, topic, minute, post_count, "
                              "round(baseline_mean::numeric,1) AS baseline_mean, "
                              "round(z_score::numeric,1) AS z_score FROM alerts WHERE topic IN " + KNOWN +
                              " ORDER BY created_at DESC LIMIT 10")
        fc = query(f"SELECT minute, topic, forecast, actual FROM forecasts "
                   f"WHERE topic IN {KNOWN} AND minute > now() - interval '60 minutes' ORDER BY minute")
        fch = query(f"SELECT minute, topic, horizon_min, forecast, actual FROM forecast_horizons "
                    f"WHERE topic IN {KNOWN} AND minute > now() - interval '6 hours' ORDER BY minute")
        geo = query(f"SELECT region, country, topic, count(*) AS posts FROM posts "
                    f"WHERE topic IN {KNOWN} AND ts > now() - interval '60 minutes' "
                    f"AND country IS NOT NULL GROUP BY 1,2,3")
        cov = query(f"SELECT count(*) FILTER (WHERE country IS NOT NULL) AS with_place, count(*) AS total "
                    f"FROM posts WHERE topic IN {KNOWN} AND ts > now() - interval '60 minutes'")
    except Exception as exc:
        st.warning(f"Waiting for the database or pipeline ({exc.__class__.__name__}).")
        return

    st.markdown(f'<div class="updated">Updated {datetime.now(TZ).strftime("%H:%M:%S")} {tz_name()}</div>',
                unsafe_allow_html=True)

    stats = stats.assign(topic_label=stats["topic"].map(label)) if not stats.empty else stats
    active = stats[stats["posts_5m"] > 0] if not stats.empty else stats
    busiest = active.iloc[0]["topic_label"] if not active.empty else "None yet"
    avg_sent = ((active["avg_sentiment_5m"] * active["posts_5m"]).sum() / active["posts_5m"].sum()
                if not active.empty else 0.0)

    kpi_strip([
        ("Posts collected", f"{int(total):,}"),
        ("Last minute", f"{int(last_min)}"),
        ("Busiest topic", busiest),
        ("Sentiment, 5 min", f"{avg_sent:+.2f}"),
        ("Buzz spikes, 24 h", f"{int(alerts_24h)}"),
    ])

    # ---- 01 activity -------------------------------------------------------
    section("01 — Activity", "Topic activity",
            "How many posts each topic is getting and how the conversation feels.")
    left, right = st.columns([3, 2])
    with left, st.container(border=True):
        panel_title(f"Posts per minute, last 30 minutes ({tz_name()})")
        if per_min.empty:
            st.caption("Waiting for data.")
        else:
            d = per_min.assign(minute=to_et(per_min["minute"]), Topic=per_min["topic"].map(label))
            topics = [t for t in TOPICS if t in set(per_min["topic"])] + \
                     [t for t in sorted(set(per_min["topic"])) if t not in TOPICS]
            show(style(alt.Chart(d).mark_line(strokeWidth=2.2, interpolate="monotone").encode(
                x=alt.X("minute:T", title=None, axis=alt.Axis(format="%H:%M", grid=False)),
                y=alt.Y("post_count:Q", title=None),
                color=alt.Color("Topic:N", scale=color_scale(topics), legend=alt.Legend(title=None)),
            ), 300))
    with right, st.container(border=True):
        panel_title("Share of volume, last 5 minutes")
        if active.empty:
            st.caption("Waiting for data.")
        else:
            d = active.rename(columns={"posts_5m": "Posts"}).assign(Topic=active["topic_label"])
            show(style(alt.Chart(d).mark_bar(cornerRadiusEnd=3, height=18).encode(
                x=alt.X("Posts:Q", title=None, axis=alt.Axis(grid=True)),
                y=alt.Y("Topic:N", sort="-x", title=None),
                color=alt.Color("Topic:N", scale=color_scale(list(active["topic"])), legend=None),
            ), 300))

    left, right = st.columns(2)
    with left, st.container(border=True):
        panel_title("Sentiment by topic, rolling 5 minutes")
        if active.empty:
            st.caption("Waiting for data.")
        else:
            d = active.rename(columns={"avg_sentiment_5m": "Sentiment"}).assign(Topic=active["topic_label"])
            show(style(alt.Chart(d).mark_bar(cornerRadiusEnd=3, height=18).encode(
                x=alt.X("Sentiment:Q", title=None, scale=alt.Scale(domain=[-1, 1])),
                y=alt.Y("Topic:N", sort="-x", title=None),
                color=alt.condition(alt.datum.Sentiment >= 0, alt.value(ACCENT), alt.value("#6e6e76")),
            ), 260))
    with right, st.container(border=True):
        panel_title("Most used keywords, last 15 minutes")
        if keywords.empty:
            st.caption("Waiting for data.")
        else:
            d = keywords.rename(columns={"matched_keyword": "Keyword", "posts": "Posts"})
            show(style(alt.Chart(d).mark_bar(cornerRadiusEnd=3, height=16, color=ACCENT).encode(
                x=alt.X("Posts:Q", title=None),
                y=alt.Y("Keyword:N", sort="-x", title=None),
            ), 260))

    # ---- 02 stream processing ----------------------------------------------
    section("02 — Stream processing", "Derived by the pipeline",
            "Calculated by a Kafka consumer as events arrive, then stored in their own tables.")
    with st.container(border=True):
        panel_title("Rolling window, last 5 minutes")
        if stats.empty:
            st.caption("Waiting for data.")
        else:
            table = stats.assign(Topic=stats["topic_label"])[
                ["Topic", "posts_5m", "avg_sentiment_5m", "avg_len_5m", "next_min_forecast"]]
            table.columns = ["Topic", "Posts", "Avg sentiment", "Avg length", "Forecast, next minute"]
            table["Avg sentiment"] = table["Avg sentiment"].map(lambda v: f"{v:+.2f}")
            table["Avg length"] = table["Avg length"].map(lambda v: f"{v:.0f}")
            table["Forecast, next minute"] = table["Forecast, next minute"].map(
                lambda v: "-" if pd.isna(v) else f"{v:.1f}")
            st.dataframe(table, hide_index=True)

    # ---- 03 forecast + alerts ----------------------------------------------
    section("03 — Prediction and anomalies", "Forecast and buzz spikes",
            "A moving-average model predicts each topic's posts per minute 1, 15 or 60 minutes ahead. "
            "A spike alert fires when a topic runs well above its recent normal.")
    left, right = st.columns([3, 2])
    with left, st.container(border=True):
        panel_title(f"Forecast against actual ({tz_name()})")
        horizon = st.radio("Horizon", ["1 minute", "15 minutes", "60 minutes"], horizontal=True, key="fc_horizon")
        h = {"1 minute": 1, "15 minutes": 15, "60 minutes": 60}[horizon]
        df = fc if h == 1 else fch[fch["horizon_min"] == h]
        if df.empty:
            need = {1: "the first full minute", 15: "about 20 minutes", 60: "about 65 minutes"}[h]
            st.caption(f"Forecasts for this horizon appear after {need} of data.")
        else:
            df = df.copy()
            df["minute"] = to_et(df["minute"])
            prev = df[["minute", "topic", "actual"]].copy()
            prev["minute"] = prev["minute"] + pd.Timedelta(minutes=h)
            both = df.merge(prev.rename(columns={"actual": "naive"}), on=["minute", "topic"], how="left")
            mae = (both["forecast"] - both["actual"]).abs().mean()
            naive_mae = (both["naive"] - both["actual"]).abs().mean()
            topic_opts = sorted(df["topic"].unique(), key=lambda t: label(t))
            choice = st.selectbox("Topic", topic_opts, format_func=label, key="fc_topic")
            one = df[df["topic"] == choice]
            long = one.melt("minute", ["actual", "forecast"], var_name="Series", value_name="Posts")
            long["Series"] = long["Series"].str.title()
            show(style(alt.Chart(long).mark_line(strokeWidth=2.2, interpolate="monotone").encode(
                x=alt.X("minute:T", title=None, axis=alt.Axis(format="%H:%M", grid=False)),
                y=alt.Y("Posts:Q", title="Posts per minute"),
                color=alt.Color("Series:N", scale=alt.Scale(domain=["Actual", "Forecast"],
                                                            range=[ACCENT, "#9aa0aa"]),
                                legend=alt.Legend(title=None)),
                strokeDash=alt.StrokeDash("Series:N", scale=alt.Scale(domain=["Actual", "Forecast"],
                                                                      range=[[1, 0], [5, 4]]), legend=None),
            ), 240))
            naive_txt = "not available yet" if pd.isna(naive_mae) else f"{naive_mae:.2f}"
            st.caption(f"Forecast error for this view: {mae:.2f} posts per minute. Repeating the previous "
                       f"{h}-minute level gives {naive_txt}."
                       + ("" if h == 1 else " Longer horizons mostly extend the current level, so they rarely "
                          "beat that simple guess by much."))
    with right, st.container(border=True):
        panel_title("Recent buzz spikes")
        if recent_alerts.empty:
            st.caption("No spikes yet. An alert fires when a topic's posts per minute is at least "
                       "2 standard deviations and at least 1.5 times above its last 10 minutes.")
        else:
            a = recent_alerts.assign(Topic=recent_alerts["topic"].map(label))
            a["Minute"] = to_et(a["minute"]).dt.strftime("%H:%M")
            a = a[["Topic", "Minute", "post_count", "baseline_mean", "z_score"]]
            a.columns = ["Topic", f"Minute ({tz_name()})", "Posts", "Normal", "Z-score"]
            st.dataframe(a, hide_index=True)

    # ---- 04 geography ------------------------------------------------------
    section("04 — Geography", "Places mentioned",
            "Where posts are about, not where their authors live: Bluesky posts carry no location. "
            "Colours show which topic each post belongs to.")
    with_place, tot = int(cov.iloc[0, 0]), int(cov.iloc[0, 1])
    if tot:
        st.caption(f"{with_place:,} of {tot:,} posts in the last hour ({with_place / tot:.0%}) name a country "
                   "or city. The rest name no place and are not on the map.")

    if geo.empty:
        with st.container(border=True):
            st.caption("No places mentioned yet in the last hour.")
        return
    geo = geo.assign(Topic=geo["topic"].map(label))
    topic_keys = [t for t in TOPICS if t in set(geo["topic"])] + \
                 [t for t in sorted(set(geo["topic"])) if t not in TOPICS]

    def stacked(df, field, height):
        return style(alt.Chart(df).mark_bar(height=20, stroke="#0b0b0c", strokeWidth=1).encode(
            x=alt.X("sum(posts):Q", title=None),
            y=alt.Y(f"{field}:N", sort="-x", title=None),
            color=alt.Color("Topic:N", scale=color_scale(topic_keys), legend=alt.Legend(title=None)),
        ), height)

    # one bubble per country: size = posts, colour = the topic that mentions it most
    rows = []
    by_country = geo.groupby(["country", "Topic"], as_index=False)["posts"].sum()
    for country, grp in by_country.groupby("country"):
        grp = grp.sort_values("posts", ascending=False)
        lat, lon = COORDS[country]
        rows.append({
            "Country": country, "lat": lat, "lon": lon, "Posts": int(grp["posts"].sum()),
            "Top topic": grp.iloc[0]["Topic"],
            "Breakdown": " · ".join(f"{t} {int(n)}" for t, n in zip(grp["Topic"], grp["posts"])),
        })
    bubbles = pd.DataFrame(rows)

    left, right = st.columns([3, 2])
    with left, st.container(border=True, height=490):
        panel_title("Countries mentioned, last hour")
        land = alt.Chart(alt.topo_feature(WORLD_TOPOJSON, "countries")).mark_geoshape(
            fill="#1b1b1f", stroke="#2e2e34", strokeWidth=0.5)
        dots = alt.Chart(bubbles).mark_circle(opacity=0.85, stroke="#0b0b0c", strokeWidth=1).encode(
            longitude="lon:Q", latitude="lat:Q",
            size=alt.Size("Posts:Q", scale=alt.Scale(range=[90, 2200]), legend=None),
            color=alt.Color("Top topic:N", scale=color_scale(topic_keys), legend=alt.Legend(title=None)),
            tooltip=["Country:N", "Posts:Q", "Breakdown:N"],
        )
        show(style(alt.layer(land, dots).project(type="naturalEarth1"), 370))
        st.caption("Bubble size is the number of posts; colour is the topic that mentions the country most. "
                   "Hover for the breakdown.")
    with right, st.container(border=True, height=490):
        panel_title("By continent, last hour")
        show(stacked(geo.groupby(["region", "Topic"], as_index=False)["posts"].sum(), "region", 370))

st.fragment(run_every=5 if live_on else None)(render)()

st.markdown(
    '<div class="foot">Source: Bluesky Jetstream, a public firehose of new posts. English posts are '
    'kept when they match a topic keyword list and sent through Kafka to Postgres. Sentiment is the VADER '
    'score from -1 to 1. Places come from a country and city lookup on the post text, so they show what '
    'posts are about, not where people are. Counts are a keyword-based sample, not all conversation on the topic.</div>',
    unsafe_allow_html=True,
)
