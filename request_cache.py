"""Persistent HTTP JSON cache shared by FootballStats providers.

Never stores API keys, and never caches error responses. Existing site data
and player snapshots are not modified by this module.
"""
import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path

DB = Path(__file__).resolve().parent / 'data' / 'provider_http_cache.sqlite3'
LOCK = threading.RLock()


def _connect():
    DB.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(DB), timeout=10)
    con.execute('CREATE TABLE IF NOT EXISTS entries (key TEXT PRIMARY KEY, body TEXT NOT NULL, expires REAL NOT NULL)')
    return con


def cache_key(provider, path, params=None):
    raw = json.dumps([provider, path, sorted((str(k), str(v)) for k, v in (params or {}).items())], ensure_ascii=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def read(provider, path, params=None, stale=False):
    k = cache_key(provider, path, params)
    with LOCK, _connect() as con:
        row = con.execute('SELECT body,expires FROM entries WHERE key=?', (k,)).fetchone()
    if row is None or (not stale and row[1] <= time.time()):
        return None
    try:
        return json.loads(row[0])
    except (ValueError, TypeError):
        return None


def write(provider, path, params, body, ttl):
    key = cache_key(provider, path, params)
    with LOCK, _connect() as con:
        con.execute('INSERT OR REPLACE INTO entries (key,body,expires) VALUES (?,?,?)',
                    (key, json.dumps(body, ensure_ascii=False), time.time() + ttl))
