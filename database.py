# database.py
# SQLite store-and-forward buffer (WAL). The database is the source of truth:
# every reading is INSERTed here BEFORE any publish attempt (synced = 0) and only
# flagged synced after the broker's QoS 1 PUBACK.
#
# Capacity / eviction policy (BUFFER_MAX_ROWS):
#   1. evict the oldest already-SYNCED rows first (the cloud already holds them), then
#   2. only if the buffer is still over capacity, evict the oldest UNSYNCED rows
#      (newest readings are kept so the operator sees the current state after an outage).
#   Every eviction is returned to the caller so it can be logged and counted.
import sqlite3
import threading

import config

_lock = threading.Lock()
_conn = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS queue (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    node_name    TEXT    NOT NULL,
    ts           INTEGER NOT NULL,      -- acquisition time, Unix epoch ms (preserved on replay)
    payload_json TEXT    NOT NULL,      -- {"ts":..., "values":{...}} client-stamped form
    synced       INTEGER NOT NULL DEFAULT 0,
    synced_at    INTEGER                -- epoch ms of PUBACK (NULL until synced)
);
CREATE INDEX IF NOT EXISTS idx_queue_unsynced ON queue (synced, node_name, ts);
"""


def init_db():
    global _conn
    _conn = sqlite3.connect(config.DB_FILE, check_same_thread=False)
    _conn.execute("PRAGMA journal_mode=WAL;")
    _conn.execute("PRAGMA synchronous=NORMAL;")
    _conn.executescript(SCHEMA)
    _conn.commit()


def save_reading(node_name, ts, payload_json):
    """Persist a reading first. Returns (row_id, evicted_synced, evicted_unsynced)."""
    with _lock:
        cur = _conn.execute(
            "INSERT INTO queue (node_name, ts, payload_json, synced) VALUES (?, ?, ?, 0)",
            (node_name, ts, payload_json),
        )
        row_id = cur.lastrowid
        ev_s = ev_u = 0
        total = _conn.execute("SELECT COUNT(*) FROM queue").fetchone()[0]
        excess = total - config.BUFFER_MAX_ROWS
        if excess > 0:
            ev_s = _conn.execute(
                "DELETE FROM queue WHERE id IN (SELECT id FROM queue WHERE synced=1 "
                "ORDER BY ts, id LIMIT ?)", (excess,)).rowcount
            rest = excess - ev_s
            if rest > 0:
                ev_u = _conn.execute(
                    "DELETE FROM queue WHERE id IN (SELECT id FROM queue WHERE synced=0 "
                    "AND id != ? ORDER BY ts, id LIMIT ?)", (row_id, rest)).rowcount
        _conn.commit()
        return row_id, ev_s, ev_u


def get_unsynced(node_name=None, limit=None):
    """Oldest-first (chronological) unsynced rows: [(id, node_name, ts, payload_json), ...]."""
    sql = "SELECT id, node_name, ts, payload_json FROM queue WHERE synced = 0"
    args = []
    if node_name:
        sql += " AND node_name = ?"
        args.append(node_name)
    sql += " ORDER BY ts ASC, id ASC"
    if limit:
        sql += " LIMIT ?"
        args.append(limit)
    with _lock:
        return _conn.execute(sql, args).fetchall()


def mark_synced(row_ids, synced_at_ms):
    with _lock:
        _conn.executemany("UPDATE queue SET synced = 1, synced_at = ? WHERE id = ?",
                          [(synced_at_ms, r) for r in row_ids])
        _conn.commit()


def count_unsynced(node_name=None):
    sql, args = "SELECT COUNT(*) FROM queue WHERE synced = 0", []
    if node_name:
        sql += " AND node_name = ?"
        args.append(node_name)
    with _lock:
        return _conn.execute(sql, args).fetchone()[0]


def count_total():
    with _lock:
        return _conn.execute("SELECT COUNT(*) FROM queue").fetchone()[0]


def close_db():
    with _lock:
        if _conn:
            _conn.close()
