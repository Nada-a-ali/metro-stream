from contextlib import closing

import altair as alt
import pandas as pd
import streamlit as st

from storage import connect

st.set_page_config(page_title="Metro Operations", page_icon="🚇", layout="wide")
st.title("Metro Operations")
st.caption("Simulated platform telemetry · Refreshes every 3 seconds")


@st.fragment(run_every="3s")
def live():
    with closing(connect()) as db:
        db.execute("BEGIN")
        total = db.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
        stations = pd.read_sql_query("""
            SELECT * FROM (
              SELECT *, ROW_NUMBER() OVER (
                PARTITION BY station_id ORDER BY observed_at DESC
              ) AS rank FROM observations
            ) WHERE rank = 1
        """, db)
        signals = pd.read_sql_query("""
            SELECT * FROM station_signals
            WHERE observed_at >= strftime('%Y-%m-%dT%H:%M:%S','now','-5 minutes')
            ORDER BY observed_at
        """, db)
    if stations.empty:
        st.info("Waiting for the first Kafka event.")
        return

    last_seen = pd.to_datetime(stations.observed_at.max(), utc=True)
    age = (pd.Timestamp.now(tz="UTC") - last_seen).total_seconds()
    if age > 15:
        st.warning(f"Last event received {age:.0f} seconds ago.")
    else:
        st.caption(f"Last observation {last_seen:%H:%M:%S} UTC")

    latest = signals.drop_duplicates("station_id", keep="last")
    first, second, third, fourth = st.columns(4)
    first.metric("Events stored", f"{total:,}")
    second.metric("Stations reporting", len(stations))
    third.metric("Mean headway", f"{stations.headway_seconds.mean() / 60:.1f} min")
    fourth.metric("Crowd alerts", f"{latest.crowd_alert.sum()}" if not latest.empty else "—")

    stations["headway_minutes"] = stations.headway_seconds / 60
    stations["occupancy"] = stations.platform_count / stations.platform_capacity
    left, right = st.columns(2)
    with left:
        st.subheader("Platform occupancy")
        st.altair_chart(alt.Chart(stations).mark_bar().encode(
            x=alt.X("occupancy:Q", title="Share of capacity", axis=alt.Axis(format="%")),
            y=alt.Y("station_name:N", title=None, sort="-x"),
            color=alt.Color("line:N", title="Line"),
            tooltip=["station_name", "platform_count", "platform_capacity"],
        ), use_container_width=True)
    with right:
        st.subheader("Time between trains")
        st.altair_chart(alt.Chart(stations).mark_circle(size=170).encode(
            x=alt.X("headway_minutes:Q", title="Minutes"),
            y=alt.Y("station_name:N", title=None, sort="-x"),
            color=alt.Color("line:N", title="Line"),
            tooltip=["station_name", "headway_seconds"],
        ), use_container_width=True)
    st.subheader("Crowd trend and unusual surges")
    st.caption("Five-minute view. Crowd alerts use smoothed occupancy of 85% or higher. Points flag readings at least 15 percentage points above forecast.")
    if signals.empty:
        st.info("Waiting for recent analytics results.")
        return
    signals["observed_at"] = pd.to_datetime(signals.observed_at, utc=True)
    signals["station_name"] = signals.station_id.map(stations.set_index("station_id").station_name)
    base = alt.Chart(signals).encode(
        x=alt.X("observed_at:T", title="Time (UTC)", scale=alt.Scale(type="utc")),
        color=alt.Color("station_name:N", title="Station"),
    )
    trend = base.mark_line().encode(
        y=alt.Y("smoothed_occupancy:Q", title="Share of capacity", axis=alt.Axis(format="%"))
    )
    surges = base.transform_filter(alt.datum.anomaly == 1).mark_point(
        size=80, filled=True
    ).encode(y="occupancy:Q", tooltip=[
        "station_name", alt.Tooltip("forecast_error:Q", format="+.0%", title="Above forecast")
    ])
    st.altair_chart(trend + surges, use_container_width=True)


live()
