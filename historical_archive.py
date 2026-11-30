"""Read-only historical season statistics from the publicly published
transfermarkt-datasets snapshot (last public update July 2026).

The download is performed once by the application, not by website visitors.
No scraping, credentials, or attempts to bypass site restrictions.
Historical snapshot is NOT a live/current-season source.
"""
from __future__ import annotations

import csv
import gzip
import os
import shutil
import sqlite3
import threading
from contextlib import closing
import unicodedata
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_ROOT = ROOT / "data" / "transfermarkt"
DB_PATH = DATA_ROOT / "historical.sqlite3"
PUBLIC_BASE = "https://pub-e682421888d945d684bcae8890b0ec20.r2.dev/data"
TABLES = ("competitions", "clubs", "players", "games", "appearances")
_LOCK = threading.Lock()
_STATE = {"status": "not_started", "step": "", "error": ""}


def normalization(text: str) -> str:
    text = unicodedata.normalize("NFKD", text or "")
    return "".join(c for c in text if not unicodedata.combining(c)).casefold().strip()


_CYRILLIC = dict(zip(
    "абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
    ["a","b","v","g","d","e","e","zh","z","i","i","k","l","m","n","o","p","r","s","t","u","f","kh","ts","ch","sh","shch","","y","","e","yu","ya"]
))


def transliterate(text: str) -> str:
    return "".join(_CYRILLIC.get(c, c) for c in normalization(text))


def _num(value):
    try:
        return int(value) if str(value or "").strip() else None
    except (ValueError, TypeError):
        return None


def _set_status(status: str, step: str = "", error: str = ""):
    with _LOCK:
        _STATE.update(status=status, step=step, error=error)


def ready() -> bool:
    return DB_PATH.exists() and DB_PATH.stat().st_size > 8192


def status() -> dict:
    with _LOCK:
        s = dict(_STATE)
    if ready():
        s["status"] = "ready"
        s["step"] = "Историческая база готова"
    s["snapshot_date"] = "2026-07-06"
    return s


def connect():
    # SQLite database is read-only: visitors cannot change the imported archive.
    con = sqlite3.connect(DB_PATH.as_uri() + "?mode=ro", uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    return con


def _download_one(table: str, folder: Path) -> Path:
    target = folder / f"{table}.csv.gz"
    if target.exists() and target.stat().st_size > 0:
        try:
            with gzip.open(target, "rt", encoding="utf-8-sig") as f:
                next(csv.reader(f))
            return target
        except (OSError, EOFError, StopIteration):
            target.unlink(missing_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    tmp.unlink(missing_ok=True)
    req = urllib.request.Request(
        f"{PUBLIC_BASE}/{table}.csv.gz",
        headers={"User-Agent": "FootballStats-StudentProject/1.0 (public dataset cache)"},
    )
    with urllib.request.urlopen(req, timeout=90) as remote, tmp.open("wb") as out:
        shutil.copyfileobj(remote, out, length=1024 * 1024)
    with gzip.open(tmp, "rt", encoding="utf-8-sig") as f:
        header = next(csv.reader(f))
        if not header:
            raise ValueError(f"Пустой файл {table}")
    tmp.replace(target)
    return target


def _csv_rows(path: Path):
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def _batch_insert(con, table, placeholders, rows, chunk=4000):
    buffer = []
    sql = f"INSERT OR IGNORE INTO {table} VALUES ({placeholders})"
    for r in rows:
        buffer.append(r)
        if len(buffer) >= chunk:
            con.executemany(sql, buffer)
            buffer.clear()
    if buffer:
        con.executemany(sql, buffer)
    con.commit()


def _import_files(files: dict[str, Path], db_path: Path):
    """Atomic SQLite import. Tested with small synthetic CSV fixtures."""
    temp = db_path.with_suffix(db_path.suffix + ".building")
    temp.unlink(missing_ok=True)
    con = sqlite3.connect(temp)
    try:
        con.executescript("""
            PRAGMA journal_mode=DELETE;
            PRAGMA synchronous=OFF;
            CREATE TABLE competitions (competition_id TEXT PRIMARY KEY, name TEXT, type TEXT, sub_type TEXT);
            CREATE TABLE clubs (club_id INTEGER PRIMARY KEY, name TEXT);
            CREATE TABLE players (player_id INTEGER PRIMARY KEY, name TEXT NOT NULL, name_search TEXT NOT NULL,
                club TEXT, country TEXT, position TEXT, birth TEXT, photo TEXT);
            CREATE TABLE games (game_id INTEGER PRIMARY KEY, competition_id TEXT NOT NULL, season INTEGER,
                date TEXT);
            CREATE TABLE appearances (player_id INTEGER, game_id INTEGER, club_id INTEGER,
                goals INTEGER, assists INTEGER, minutes INTEGER, yellow INTEGER, red INTEGER,
                PRIMARY KEY(player_id,game_id));
        """)
        _set_status("importing", "Соревнования")
        _batch_insert(con, "competitions", "?,?,?,?", (
            (r.get("competition_id"), r.get("name"), r.get("type"), r.get("sub_type"))
            for r in _csv_rows(files["competitions"]) if r.get("competition_id")
        ))
        _set_status("importing", "Клубы")
        _batch_insert(con, "clubs", "?,?", (
            (_num(r.get("club_id")), r.get("name"))
            for r in _csv_rows(files["clubs"]) if _num(r.get("club_id")) is not None
        ))
        _set_status("importing", "Профили футболистов")
        _batch_insert(con, "players", "?,?,?,?,?,?,?,?", (
            (_num(r.get("player_id")), r.get("name"), normalization(r.get("name")),
             r.get("current_club_name"), r.get("country_of_citizenship"),
             r.get("sub_position") or r.get("position"), r.get("date_of_birth"),
             r.get("image_url"))
            for r in _csv_rows(files["players"]) if _num(r.get("player_id")) is not None and r.get("name")
        ))
        _set_status("importing", "Матчи и сезоны")
        _batch_insert(con, "games", "?,?,?,?", (
            (_num(r.get("game_id")), r.get("competition_id"),
             _num(r.get("season")), r.get("date"))
            for r in _csv_rows(files["games"]) if _num(r.get("game_id")) is not None
        ))
        _set_status("importing", "Выступления игроков — самый большой файл")
        _batch_insert(con, "appearances", "?,?,?,?,?,?,?,?", (
            (_num(r.get("player_id")), _num(r.get("game_id")), _num(r.get("player_club_id")),
             _num(r.get("goals")), _num(r.get("assists")), _num(r.get("minutes_played")),
             _num(r.get("yellow_cards")), _num(r.get("red_cards")))
            for r in _csv_rows(files["appearances"])
            if _num(r.get("player_id")) is not None and _num(r.get("game_id")) is not None
        ))
        con.executescript("""
            CREATE INDEX idx_player_search ON players(name_search);
            CREATE INDEX idx_apps_player ON appearances(player_id);
            CREATE INDEX idx_apps_game ON appearances(game_id);
            CREATE INDEX idx_games_season ON games(season);
        """)
        n = con.execute("SELECT COUNT(*) FROM appearances").fetchone()[0]
        if n < 1:
            raise ValueError("Не найдено выступлений футболистов")
        con.commit()
        con.close()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        temp.replace(db_path)
        return n
    finally:
        try:
            con.close()
        except Exception:
            pass
        temp.unlink(missing_ok=True)


def ensure_archive():
    if ready():
        _set_status("ready", "Историческая база готова")
        return
    try:
        DATA_ROOT.mkdir(parents=True, exist_ok=True)
        sources = {}
        for name in TABLES:
            _set_status("downloading", f"Загрузка исторических данных: {name}")
            sources[name] = _download_one(name, DATA_ROOT)
        _import_files(sources, DB_PATH)
        _set_status("ready", "Историческая база готова")
    except Exception as exc:
        _set_status("error", "Исторический архив временно недоступен", str(exc)[:350])


def start_once():
    if ready():
        _set_status("ready", "Историческая база готова")
        return
    with _LOCK:
        if _STATE["status"] in {"downloading", "importing"}:
            return
        _STATE.update(status="downloading", step="Начинаем загрузку", error="")
    threading.Thread(target=ensure_archive, daemon=True, name="footballstats-historical-download").start()


def search_players(query: str, limit: int = 35):
    if not ready() or len(query.strip()) < 2:
        return []
    term = transliterate(query)
    term = {"messi": "messi", "ronaldu": "ronaldo", "mbappe": "mbapp", "yamal": "yamal"}.get(term, term)
    with closing(connect()) as con:
        return [dict(r) for r in con.execute(
            "SELECT player_id, name, club, country, photo FROM players "
            "WHERE name_search LIKE ? ORDER BY CASE WHEN name_search = ? THEN 0 ELSE 1 END, name LIMIT ?",
            (f"%{term}%", term, min(max(limit, 1), 50)),
        ).fetchall()]


def profile(player_id: int):
    if not ready():
        return None
    with closing(connect()) as con:
        r = con.execute("SELECT * FROM players WHERE player_id=?", (player_id,)).fetchone()
        return dict(r) if r else None


def seasons(player_id: int):
    if not ready():
        return []
    with closing(connect()) as con:
        return [r[0] for r in con.execute(
            "SELECT DISTINCT g.season FROM appearances a JOIN games g ON g.game_id=a.game_id "
            "WHERE a.player_id=? AND g.season IS NOT NULL ORDER BY g.season DESC",
            (player_id,),
        )]


def _national_competition(comp_id: str, name: str, type_: str, sub_type: str) -> bool:
    code = (comp_id or "").upper()
    if code in {"FIWC", "EM", "COPA", "AFCON", "ASIA", "CNL", "EURO", "WM", "WMQ"}:
        return True
    words = " ".join([name or "", type_ or "", sub_type or ""]).lower()
    return any(x in words for x in (
        "national team", "national-team", "fifa world cup", "uefa euro", "copa américa",
        "copa america", "africa cup of nations", "afc asian cup",
    ))


def season_competitions(player_id: int, season: int):
    """No cross-provider sums. One appearance per game per player in this snapshot."""
    if not ready():
        return []
    with closing(connect()) as con:
        rows = con.execute("""
            SELECT g.competition_id AS code, COALESCE(c.name,g.competition_id) AS name,
                   COALESCE(c.type,'') AS type, COALESCE(c.sub_type,'') AS sub_type,
                   COUNT(DISTINCT a.game_id) AS matches,
                   SUM(a.goals) AS goals, SUM(a.assists) AS assists,
                   SUM(a.minutes) AS minutes, SUM(a.yellow) AS yellow, SUM(a.red) AS red,
                   COUNT(a.goals) AS goals_known, COUNT(a.assists) AS assists_known,
                   COUNT(a.minutes) AS minutes_known, COUNT(a.yellow) AS yellow_known,
                   COUNT(a.red) AS red_known,
                   GROUP_CONCAT(DISTINCT cl.name) AS clubs
            FROM appearances a JOIN games g ON g.game_id=a.game_id
            LEFT JOIN competitions c ON c.competition_id=g.competition_id
            LEFT JOIN clubs cl ON cl.club_id=a.club_id
            WHERE a.player_id=? AND g.season=?
            GROUP BY g.competition_id,c.name,c.type,c.sub_type
            ORDER BY matches DESC, name
        """, (player_id, season)).fetchall()
    out = []
    for r in rows:
        rec = dict(r)
        # Unknown data in one match makes the group total unknown.
        # Display a dash, never present a partial sum as the full one.
        for metric in ("goals", "assists", "minutes", "yellow", "red"):
            if rec[metric + "_known"] < rec["matches"]:
                rec[metric] = None
        rec["national"] = _national_competition(rec["code"], rec["name"], rec["type"], rec["sub_type"])
        out.append(rec)
    return out


def career(player_id: int):
    if not ready():
        return []
    with closing(connect()) as con:
        return [dict(r) for r in con.execute("""
            SELECT COALESCE(cl.name,'Неизвестный клуб') AS club,
                   MIN(g.season) AS first_season, MAX(g.season) AS last_season,
                   COUNT(DISTINCT a.game_id) AS matches,
                   SUM(a.goals) AS goals
            FROM appearances a JOIN games g ON g.game_id=a.game_id
            LEFT JOIN clubs cl ON cl.club_id=a.club_id
            WHERE a.player_id=? AND a.club_id IS NOT NULL
            GROUP BY a.club_id,cl.name ORDER BY first_season, club
        """, (player_id,))]


def totals(rows):
    result = {"matches": 0}
    for key in ("goals", "assists", "minutes", "yellow", "red"):
        values = [r[key] for r in rows if r[key] is not None]
        result[key] = sum(values) if len(values) == len(rows) and rows else None
    result["matches"] = sum(r["matches"] for r in rows)
    return result
