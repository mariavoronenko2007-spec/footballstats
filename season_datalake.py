"""Historic player/season/competition data from the published salimt dataset.

The CSVs are Git LFS assets hosted publicly by their publisher.  FootballStats
reads a snapshot, not live scores.  No site scraping or API-limit bypasses.
A previously built SQLite database is preserved if a refresh fails.
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from contextlib import closing
import os
from pathlib import Path
import re
import sqlite3
import threading
import unicodedata
import urllib.request

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data" / "salimt"
DB_PATH = DATA_DIR / "seasons.sqlite3"
# Verified paths in the repository tree (README mentions an obsolete /raw/ prefix).
# These are published Git LFS files. Some environments cannot download them;
# keep a detailed error and retain any already-imported SQLite database.
BASE = "https://media.githubusercontent.com/media/salimt/football-datasets/main/datalake/transfermarkt"
ALT_BASE = "https://github.com/salimt/football-datasets/raw/refs/heads/main/datalake/transfermarkt"
RAW_BASE = "https://raw.githubusercontent.com/salimt/football-datasets/main/datalake/transfermarkt"
REPOSITORY = "https://github.com/salimt/football-datasets"
LOCK = threading.RLock()
STATE = {"status": "not_started", "step": "", "error": "", "source": "salimt/football-datasets"}
SCHEMA_VERSION = "1"
# Soft cap prevents accidentally downloading an unexpectedly giant or wrong file.
MAX_FILE_BYTES = 300 * 1024 * 1024


def normalize(value):
    value = unicodedata.normalize("NFKD", str(value or ""))
    return "".join(ch for ch in value if not unicodedata.combining(ch)).casefold().strip()


CYR = dict(zip("абвгдеёжзийклмнопрстуфхцчшщъыьэюя", [
    "a", "b", "v", "g", "d", "e", "e", "zh", "z", "i", "i", "k", "l", "m", "n", "o", "p", "r", "s", "t", "u", "f", "kh", "ts", "ch", "sh", "shch", "", "y", "", "e", "yu", "ya"
]))


def translit(value):
    return "".join(CYR.get(ch, ch) for ch in normalize(value))


def number(value, *, dash_zero=False):
    """Parse Transfermarkt -- notation; dash is zero for count stats only."""
    if value is None:
        return None
    raw = str(value).strip().replace("\xa0", "").replace("’", "'")
    if raw in ("-", "–", "—"):
        return 0 if dash_zero else None
    if not raw:
        return None
    raw = raw.replace("'", "").replace(".", "").replace(",", "")
    try:
        return int(raw)
    except ValueError:
        return None


def season_year(value):
    """08/09 -> 2008; 99/00 -> 1999; 2024 -> 2024."""
    value = str(value or "").strip()
    if re.fullmatch(r"\d{4}", value):
        return int(value)
    match = re.fullmatch(r"(\d{2})/(\d{2})", value)
    if match:
        start = int(match.group(1))
        return 2000 + start if start <= 40 else 1900 + start
    match = re.fullmatch(r"(\d{4})/(\d{2,4})", value)
    return int(match.group(1)) if match else None


def competition_code(url, name):
    url = str(url or "")
    match = re.search(r"/(?:wettbewerb|pokalwettbewerb)/([A-Za-z0-9_-]+)", url)
    if match:
        return match.group(1).upper()
    return "name:" + normalize(name or "Неизвестный турнир")


def is_national(code, name):
    code = str(code).upper()
    name = normalize(name)
    if "club world cup" in name or "fifa club world cup" in name:
        return False
    return code in {"WM", "EM", "COPA", "WMQ", "FIWC", "AFCON", "ASIA"} or any(
        phrase in name for phrase in ("national team", "world cup", "copa america", "copa américa", "uefa european championship", "uefa nations league")
    )


def _state(status, step="", error=""):
    with LOCK:
        STATE.update(status=status, step=step, error=error)


def ready():
    if not DB_PATH.is_file() or DB_PATH.stat().st_size < 8192:
        return False
    try:
        with sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=1) as con:
            return con.execute("SELECT value FROM metadata WHERE key='version'").fetchone() == (SCHEMA_VERSION,)
    except sqlite3.Error:
        return False


def status():
    with LOCK:
        state = dict(STATE)
    if ready():
        state.update(status="ready", step="Историческая база загружена")
        with closing(connect()) as con:
            state["players"] = con.execute("SELECT count(*) FROM players").fetchone()[0]
            state["season_rows"] = con.execute("SELECT count(*) FROM performances").fetchone()[0]
            meta = con.execute("SELECT key,value FROM metadata").fetchall()
            state.update({row["key"]: row["value"] for row in meta if row["key"] != "version"})
    elif state["status"] == "ready":
        state.update(status="not_started", step="Историческая база ещё не загружена")
    return state


def connect():
    con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=15)
    con.row_factory = sqlite3.Row
    return con


def _csv_header(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        return next(csv.reader(f))


def _validate_csv(path: Path, table: str) -> None:
    """Reject HTML errors, LFS pointers and files from an unrelated release."""
    required = ({"player_id", "player_name"} if table == "player_profiles"
                else {"player_id", "season", "competition_name", "team_name", "nb_on_pitch"})
    with path.open("rb") as f:
        prefix = f.read(200)
    if prefix.startswith(b"version https://git-lfs.github.com/spec/v1"):
        raise ValueError("Сервер вернул указатель Git LFS вместо CSV")
    if b"<html" in prefix.lower() or b"<!doctype" in prefix.lower():
        raise ValueError("Сервер вернул HTML вместо CSV")
    try:
        header = set(_csv_header(path))
    except (UnicodeError, csv.Error, StopIteration) as exc:
        raise ValueError("Невозможно прочитать заголовок CSV") from exc
    if not required.issubset(header):
        raise ValueError(f"Неподходящие колонки в {table}: {sorted(required - header)}")


def _download_one(table):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    filename = f"{table}.csv"
    target = DATA_DIR / filename
    if target.is_file() and target.stat().st_size:
        try:
            _validate_csv(target, table)
            return target
        except ValueError:
            # Preserve the bad bytes for diagnosis, then retry from the publisher.
            bad_file = target.with_suffix(".invalid")
            target.replace(bad_file)
    tmp = target.with_suffix(".part")
    attempts = []
    for base in (BASE, ALT_BASE, RAW_BASE):
        tmp.unlink(missing_ok=True)
        url = f"{base}/{table}/{filename}"
        try:
            request = urllib.request.Request(url, headers={
                "User-Agent": "FootballStatsAcademicDemo/1.1",
                "Accept": "text/csv,application/octet-stream,*/*"})
            with urllib.request.urlopen(request, timeout=45) as response, tmp.open("wb") as stream:
                content_size = response.headers.get("Content-Length")
                if content_size and int(content_size) > MAX_FILE_BYTES:
                    raise ValueError("Файл больше лимита безопасности 300 МБ")
                total = 0
                while chunk := response.read(256 * 1024):
                    total += len(chunk)
                    if total > MAX_FILE_BYTES:
                        raise ValueError("Файл больше лимита безопасности 300 МБ")
                    stream.write(chunk)
            _validate_csv(tmp, table)
            tmp.replace(target)
            return target
        except (OSError, ValueError, UnicodeError) as exc:
            attempts.append(f"{base.split('/')[2]}: {str(exc)[:120]}")
        finally:
            tmp.unlink(missing_ok=True)
    raise RuntimeError(f"Не удалось получить {filename}. " + " | ".join(attempts))


def _read(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def _batches(con, sql, generator, batch=6000):
    buf = []
    for item in generator:
        buf.append(item)
        if len(buf) >= batch:
            con.executemany(sql, buf)
            buf.clear()
    if buf:
        con.executemany(sql, buf)
    con.commit()


def _parse_profile(r):
    pid = number(r.get("player_id"))
    name = (r.get("player_name") or "").strip()
    if not pid or not name:
        return None
    return (pid, re.sub(r"\s*\(\d+\)$", "", name), normalize(name),
            r.get("Current club") or r.get("current_club") or "",
            r.get("Citizenship") or r.get("citizenship") or "",
            r.get("Position") or r.get("position") or "",
            r.get("Date of birth") or r.get("date_of_birth") or "",
            r.get("player_image_url") or "")


def _senior_competition(name, team):
    """Omit explicitly youth-level events, not ordinary lower professional divisions."""
    title = normalize(name)
    club = normalize(team)
    if any(term in title for term in ("youth league", "premier league 2", "u19", "u-19", "u17", "u-17", "u21", "u-21", "u23", "u-23", "primavera", "a-junioren", "b-junioren", "junioren-bundesliga")):
        return False
    if re.search(r"\b(?:u-?17|u-?19|u-?21|u-?23)\b", club):
        return False
    return True


def _parse_performance(r):
    pid = number(r.get("player_id"))
    season = season_year(r.get("season"))
    name = str(r.get("competition_name") or "").strip()
    if not pid or season is None or not name:
        return None
    code = competition_code(r.get("competition_url"), name)
    team = (r.get("team_name") or "").strip()
    if not _senior_competition(name, team):
        return None
    count_fields = ("nb_on_pitch", "goals", "assists", "yellow_cards", "second_yellow_cards", "direct_red_cards")
    values = {field: number(r.get(field), dash_zero=True) for field in count_fields}
    # A dash on minutes can indicate unknown, unlike goal tally zero.
    minutes = number(r.get("minutes_played"), dash_zero=False)
    return (pid, season, code, name, team, *[values[field] for field in count_fields], minutes)


def import_files(profiles: Path, performances: Path, dest: Path = DB_PATH):
    """Import atomically, never destroy an existing successful archive."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".building")
    tmp.unlink(missing_ok=True)
    _validate_csv(profiles, "player_profiles")
    _validate_csv(performances, "player_performances")
    con = sqlite3.connect(tmp)
    try:
        con.executescript("""
            PRAGMA journal_mode=DELETE;
            CREATE TABLE metadata (key TEXT PRIMARY KEY,value TEXT);
            CREATE TABLE players (player_id INTEGER PRIMARY KEY, name TEXT NOT NULL, name_search TEXT,
              club TEXT, country TEXT, position TEXT, birth TEXT, photo TEXT);
            CREATE TABLE performances (player_id INTEGER, season INTEGER, code TEXT, name TEXT, club TEXT,
              matches INTEGER, goals INTEGER, assists INTEGER, yellow INTEGER, second_yellow INTEGER, red INTEGER, minutes INTEGER,
              UNIQUE(player_id, season, code, club));
        """)
        _state("importing", "Импорт профилей")
        _batches(con, "INSERT OR REPLACE INTO players VALUES (?,?,?,?,?,?,?,?)",
                 (rec for row in _read(profiles) if (rec := _parse_profile(row))))
        _state("importing", "Импорт статистики сезонов и турниров")
        _batches(con, """INSERT INTO performances VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
          ON CONFLICT(player_id,season,code,club) DO UPDATE SET
          matches=excluded.matches,goals=excluded.goals,assists=excluded.assists,
          yellow=excluded.yellow,second_yellow=excluded.second_yellow,red=excluded.red,minutes=excluded.minutes""",
                 (rec for row in _read(performances) if (rec := _parse_performance(row))))
        con.executescript("""
          CREATE INDEX idx_names ON players(name_search);
          CREATE INDEX idx_perf_player ON performances(player_id, season);
          CREATE INDEX idx_perf_season_code ON performances(season, code);
        """)
        n_players = con.execute("SELECT count(*) FROM players").fetchone()[0]
        n_rows = con.execute("SELECT count(*) FROM performances").fetchone()[0]
        if not n_players or not n_rows:
            raise ValueError("База пуста; импорт отменён")
        con.execute("INSERT INTO metadata VALUES ('version',?)", (SCHEMA_VERSION,))
        con.execute("INSERT INTO metadata VALUES ('imported_utc',?)",
                    (datetime.now(timezone.utc).isoformat(timespec="seconds"),))
        con.execute("INSERT INTO metadata VALUES ('source',?)", (REPOSITORY,))
        con.commit()
        con.close()
        tmp.replace(dest)
        _state("ready", "База готова")
        return n_players, n_rows
    finally:
        con.close() if con else None
        tmp.unlink(missing_ok=True)


def ensure_archive():
    if ready():
        _state("ready", "База готова")
        return
    try:
        _state("downloading", "Загружаем профили")
        profiles = _download_one("player_profiles")
        _state("downloading", "Загружаем сезонные показатели (около 150 МБ)")
        performances = _download_one("player_performances")
        import_files(profiles, performances)
        _state("ready", "База готова")
    except Exception as exc:
        _state("error", "Новая историческая база недоступна", str(exc)[:800])
        # Older dataset remains a fallback; the site must stay usable.
        try:
            import historical_archive
            historical_archive.start_once()
        except Exception:
            pass


def start_once():
    if ready():
        _state("ready", "База готова")
        return
    with LOCK:
        if STATE["status"] in ("downloading", "importing"):
            return
        STATE.update(status="downloading", step="Подключение исторической базы", error="")
    threading.Thread(target=ensure_archive, name="season-datalake", daemon=True).start()


def search_players(query, limit=35):
    if not ready() or len(query.strip()) < 2:
        return []
    term = translit(query)
    # Conventional Russian transliteration differs from some Latin football names.
    term = {"ronaldu": "ronaldo", "ronaldinyo": "ronaldinho", "messi": "messi"}.get(term, term)
    with closing(connect()) as con:
        return [dict(row) for row in con.execute("""SELECT player_id,name,club,country,photo FROM players
          WHERE name_search LIKE ? ORDER BY CASE WHEN name_search=? THEN 0 ELSE 1 END,name LIMIT ?""",
          (f"%{term}%", term, max(1,min(50,limit)))).fetchall()]


def profile(pid):
    if not ready():
        return None
    with closing(connect()) as con:
        row = con.execute("SELECT * FROM players WHERE player_id=?", (pid,)).fetchone()
        return dict(row) if row else None


def seasons(pid):
    if not ready():
        return []
    with closing(connect()) as con:
        return [row[0] for row in con.execute("SELECT DISTINCT season FROM performances WHERE player_id=? ORDER BY season DESC", (pid,))]


def season_competitions(pid, season):
    if not ready():
        return []
    with closing(connect()) as con:
        rows = con.execute("""SELECT code,name,GROUP_CONCAT(DISTINCT club) AS clubs,
            SUM(matches) AS matches,SUM(goals) AS goals,SUM(assists) AS assists,SUM(minutes) AS minutes,
            SUM(yellow) AS yellow,SUM(second_yellow) AS second_yellow,SUM(red) AS red,
            COUNT(*) AS row_count,COUNT(matches) AS match_known,
            COUNT(goals) AS goal_known,COUNT(assists) AS assist_known,COUNT(minutes) AS minute_known,
            COUNT(yellow) AS yellow_known,COUNT(red) AS red_known
            FROM performances WHERE player_id=? AND season=?
            GROUP BY code,name ORDER BY matches DESC,name""", (pid,season)).fetchall()
    ret = []
    for row in rows:
        rec = dict(row)
        count = rec["row_count"]
        for col, check in (("matches","match_known"),("goals","goal_known"),
                           ("assists","assist_known"),("minutes","minute_known"),
                           ("yellow","yellow_known"),("red","red_known")):
            if rec[check] != count:
                rec[col] = None
        rec["national"] = is_national(rec["code"],rec["name"])
        ret.append(rec)
    return ret


def career(pid):
    if not ready():
        return []
    with closing(connect()) as con:
        return [dict(row) for row in con.execute("""SELECT club,MIN(season) AS first_season,
            MAX(season) AS last_season,SUM(matches) AS matches,SUM(goals) AS goals
            FROM performances WHERE player_id=? AND club!='' GROUP BY club ORDER BY first_season,club""", (pid,)).fetchall()]


def totals(rows):
    result = {}
    for col in ("matches","goals","assists","minutes","yellow","red"):
        result[col] = sum(row[col] for row in rows) if rows and all(row.get(col) is not None for row in rows) else None
    return result


def coverage_report(limit=20):
    """Facts from the *actually imported* database, not promotional dataset claims."""
    if not ready():
        return {"ready": False, "error": status().get("error", ""), "source": REPOSITORY}
    with closing(connect()) as con:
        rows = [dict(row) for row in con.execute("""
          SELECT code,MAX(name) AS name,COUNT(DISTINCT player_id) AS players,
          COUNT(DISTINCT season) AS seasons,MIN(season) AS first_season,MAX(season) AS last_season,
          COUNT(*) AS records,SUM(CASE WHEN minutes IS NULL THEN 1 ELSE 0 END) AS minutes_missing
          FROM performances GROUP BY code ORDER BY records DESC LIMIT ?
        """, (max(1,min(limit,100)),)).fetchall()]
        total_players = con.execute("SELECT COUNT(*) FROM players").fetchone()[0]
        total_records = con.execute("SELECT COUNT(*) FROM performances").fetchone()[0]
        selected = [dict(row) for row in con.execute("""
          SELECT code,MAX(name) AS name,COUNT(DISTINCT player_id) AS players,
          COUNT(DISTINCT season) AS seasons,MIN(season) AS first_season,
          MAX(season) AS last_season,COUNT(*) AS records
          FROM performances WHERE code IN ('RU1','RUP','CL','GB1','ES1','FR1','IT1','L1')
          GROUP BY code ORDER BY code
        """).fetchall()]
    with closing(connect()) as con:
        imported = con.execute("SELECT value FROM metadata WHERE key='imported_utc'").fetchone()
        date = imported[0] if imported else None
    return {"ready": True, "source": REPOSITORY, "imported_utc": date, "players": total_players,
            "season_rows": total_records, "top_competitions": rows, "selected_competitions": selected,
            "note": "Количество строк не доказывает полноту всех матчей или сезонов."}
