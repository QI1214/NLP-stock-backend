"""Small durable state store sharing the configured SQLite location."""
import json
import os
import sqlite3
from contextlib import contextmanager

if __package__:
    from . import intel
else:
    import intel


@contextmanager
def connect():
    os.makedirs(os.path.dirname(os.path.abspath(intel.DB_PATH)), exist_ok=True)
    conn = sqlite3.connect(intel.DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS market_cache (key TEXT PRIMARY KEY, stored_at REAL NOT NULL, payload TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS background_jobs (id TEXT PRIMARY KEY, updated_at REAL NOT NULL, payload TEXT NOT NULL)")
        yield conn
        conn.commit()
    finally:
        conn.close()


def cache_get(key):
    with connect() as conn:
        row = conn.execute("SELECT stored_at,payload FROM market_cache WHERE key=?", (json.dumps(key),)).fetchone()
    return (row[0], json.loads(row[1])) if row else None


def cache_put(key, stamp, payload):
    with connect() as conn:
        conn.execute("INSERT OR REPLACE INTO market_cache VALUES(?,?,?)", (json.dumps(key), stamp, json.dumps(payload,ensure_ascii=False,allow_nan=False)))
        conn.execute("DELETE FROM market_cache WHERE key NOT IN (SELECT key FROM market_cache ORDER BY stored_at DESC LIMIT 256)")


def job_put(job, stamp):
    with connect() as conn:
        conn.execute("INSERT OR REPLACE INTO background_jobs VALUES(?,?,?)", (job["job_id"],stamp,json.dumps(job,ensure_ascii=False,allow_nan=False)))
        conn.execute("DELETE FROM background_jobs WHERE json_extract(payload,'$.state') IN ('succeeded','failed') AND id NOT IN (SELECT id FROM background_jobs ORDER BY updated_at DESC LIMIT 128)")


def jobs_get(cutoff):
    with connect() as conn:
        conn.execute("DELETE FROM background_jobs WHERE updated_at<? AND json_extract(payload,'$.state') IN ('succeeded','failed')", (cutoff,))
        rows = conn.execute("SELECT payload FROM background_jobs ORDER BY updated_at DESC LIMIT 136").fetchall()
    return [json.loads(row[0]) for row in rows]
