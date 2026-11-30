"""Local cache for league-wide API-Football imports.

This cache stores only the provider's observed records, never invents missing
players/competitions or claims completeness when pagination is restricted.
"""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent / "data" / "league_cache.sqlite3"


def _connect():
    DB_PATH.parent.mkdir(exist_ok=True, parents=True)
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.execute("PRAGMA busy_timeout=10000")
    con.executescript("""
        CREATE TABLE IF NOT EXISTS imports (
            league INTEGER NOT NULL, season INTEGER NOT NULL,
            league_name TEXT NOT NULL, pages_fetched INTEGER NOT NULL,
            total_pages INTEGER NOT NULL, players_count INTEGER NOT NULL,
            imported_at TEXT NOT NULL,
            PRIMARY KEY (league, season)
        );
        CREATE TABLE IF NOT EXISTS players (
            league INTEGER NOT NULL, season INTEGER NOT NULL,
            player_id INTEGER NOT NULL, name TEXT NOT NULL,
            payload TEXT NOT NULL,
            PRIMARY KEY (league, season, player_id)
        );
        CREATE INDEX IF NOT EXISTS by_player_season ON players (player_id, season);
    """)
    return con


def save_import(league, season, league_name, pages_fetched, total_pages, rows):
    """Replace an import atomically only after all requested pages succeeded."""
    unique = {}
    for row in rows:
        player = row.get("player") or {}
        try:
            pid = int(player.get("id"))
        except (ValueError, TypeError):
            continue
        if pid > 0:
            unique[pid] = row
    imported_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connect() as con:
        con.execute("DELETE FROM players WHERE league=? AND season=?", (league, season))
        con.executemany(
            "INSERT INTO players (league, season, player_id, name, payload) VALUES (?,?,?,?,?)",
            [(league, season, pid, str(row.get("player", {}).get("name") or pid),
              json.dumps(row, ensure_ascii=False)) for pid, row in unique.items()]
        )
        con.execute("""INSERT INTO imports
            (league, season, league_name, pages_fetched, total_pages, players_count, imported_at)
            VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(league,season) DO UPDATE SET
            league_name=excluded.league_name,
            pages_fetched=excluded.pages_fetched, total_pages=excluded.total_pages,
            players_count=excluded.players_count, imported_at=excluded.imported_at
            """, (league, season, league_name, pages_fetched, total_pages,
                  len(unique), imported_at))
    return len(unique)


def import_summaries(season=None):
    with _connect() as con:
        con.row_factory = sqlite3.Row
        if season is None:
            rows = con.execute("SELECT * FROM imports ORDER BY season DESC, league_name").fetchall()
        else:
            rows = con.execute("SELECT * FROM imports WHERE season=? ORDER BY league_name", (season,)).fetchall()
        return [dict(row) | {"complete": row["pages_fetched"] >= row["total_pages"]}
                for row in rows]


def imported_players(league, season):
    with _connect() as con:
        con.row_factory = sqlite3.Row
        rows = con.execute("SELECT player_id, name FROM players WHERE league=? AND season=? ORDER BY name",
                           (league, season)).fetchall()
        return [dict(r) for r in rows]


def cached_player_rows(player_id, season):
    """Merge snapshots from several league imports without double-counting.

    An individual player may occur in both La Liga and UCL imports. If both
    payloads contain the same team+competition statistics, use the most recently
    imported snapshot once. Keep two teams in one league separate (transfers).
    """
    with _connect() as con:
        rows = con.execute("""SELECT p.payload FROM players p
            JOIN imports i ON i.league=p.league AND i.season=p.season
            WHERE p.player_id=? AND p.season=?
            ORDER BY i.imported_at DESC, p.league ASC""",
            (player_id, season)).fetchall()
    deduped = {}
    player_info = None
    for raw, in rows:
        item = json.loads(raw)
        if player_info is None:
            player_info = item.get("player") or {}
        for stat in item.get("statistics") or []:
            lid = (stat.get("league") or {}).get("id")
            team_id = (stat.get("team") or {}).get("id")
            if lid is not None:
                deduped.setdefault((str(lid), str(team_id)), stat)
    return [{"player": player_info, "statistics": list(deduped.values())}] if deduped else []
