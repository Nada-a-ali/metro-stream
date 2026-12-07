import os
import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS observations (
  event_id TEXT PRIMARY KEY, observed_at TEXT NOT NULL, station_id TEXT NOT NULL,
  station_name TEXT NOT NULL, line TEXT NOT NULL, platform_count INTEGER NOT NULL,
  platform_capacity INTEGER NOT NULL, headway_seconds INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS observations_recent ON observations(observed_at);
CREATE TABLE IF NOT EXISTS station_signals (
  event_id TEXT PRIMARY KEY, observed_at TEXT NOT NULL, station_id TEXT NOT NULL,
  occupancy REAL NOT NULL, smoothed_occupancy REAL NOT NULL,
  expected_occupancy REAL, forecast_error REAL, anomaly INTEGER NOT NULL,
  crowd_alert INTEGER NOT NULL, samples INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS signals_station_time
ON station_signals(station_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS signals_recent ON station_signals(observed_at);
"""


def connect():
    db = sqlite3.connect(os.getenv("DATABASE_PATH", "/data/metro.sqlite3"), timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def archive(db, event):
    db.execute("""
        INSERT INTO observations VALUES (
          :event_id, :observed_at, :station_id, :station_name, :line,
          :platform_count, :platform_capacity, :headway_seconds
        ) ON CONFLICT(event_id) DO NOTHING
    """, event)


def analyze(db, event):
    prior = db.execute("""
        SELECT smoothed_occupancy, samples FROM station_signals
        WHERE station_id = ? ORDER BY observed_at DESC, rowid DESC LIMIT 1
    """, (event["station_id"],)).fetchone()
    occupancy = event["platform_count"] / event["platform_capacity"]
    expected, samples = prior if prior else (None, 0)
    error = occupancy - expected if expected is not None else None
    smoothed = expected + 0.25 * error if expected is not None else occupancy
    db.execute("""
        INSERT INTO station_signals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(event_id) DO NOTHING
    """, (
        event["event_id"], event["observed_at"], event["station_id"], occupancy,
        smoothed, expected, error, int(samples >= 6 and error >= 0.15),
        int(smoothed >= 0.85), samples + 1,
    ))
