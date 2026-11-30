"""StatsBomb Open Data adapter: permission-friendly public *archive*, not a live API.

Source: https://github.com/hudl/open-data . No external key required.
Imports explicit batches of publicly released matches into local SQLite.
A complete import means all *published match files* were read, NOT that the
original real-world competition or season was published in full.
"""
from __future__ import annotations

import asyncio
import os
import sqlite3
from contextlib import contextmanager
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import httpx

BASE = "https://raw.githubusercontent.com/hudl/open-data/master/data"
ROOT = Path(__file__).resolve().parent
DB_PATH = Path(os.getenv("FOOTBALL_STATS_DB", str(ROOT / "data" / "statsbomb.sqlite3")))
_CATALOG_CACHE = {"at": 0.0, "data": None}
_MATCH_CACHE = {}


def connect():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=20)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    c.executescript("""
      CREATE TABLE IF NOT EXISTS sb_competitions (
        competition_id INTEGER NOT NULL, season_id INTEGER NOT NULL,
        name TEXT NOT NULL, season_name TEXT NOT NULL, published_matches INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (competition_id, season_id)
      );
      CREATE TABLE IF NOT EXISTS sb_matches (
        match_id INTEGER PRIMARY KEY, competition_id INTEGER NOT NULL,
        season_id INTEGER NOT NULL, match_date TEXT NOT NULL,
        team_home TEXT NOT NULL, team_away TEXT NOT NULL, updated_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS sb_match_comp_idx ON sb_matches(competition_id,season_id);
      CREATE TABLE IF NOT EXISTS sb_player_match (
        match_id INTEGER NOT NULL, player_id INTEGER NOT NULL,
        player_name TEXT NOT NULL, team_name TEXT NOT NULL,
        matches INTEGER NOT NULL, goals INTEGER NOT NULL,
        assists INTEGER NOT NULL, shots INTEGER NOT NULL,
        PRIMARY KEY (match_id, player_id),
        FOREIGN KEY (match_id) REFERENCES sb_matches(match_id)
      );
      CREATE INDEX IF NOT EXISTS sb_player_idx ON sb_player_match(player_id);
    """)
    return c


@contextmanager
def db_session():
    connection = connect()
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def ascii_name(s: str) -> str:
    raw = unicodedata.normalize('NFKD', s or '')
    return ' '.join(''.join(ch for ch in raw if not unicodedata.combining(ch)).casefold().replace('-', ' ').split())


async def fetch_json(relative_path: str):
    """Only fixed-format paths constructed from numeric IDs may be requested."""
    async with httpx.AsyncClient(timeout=30, follow_redirects=False) as client:
        r = await client.get(f"{BASE}/{relative_path}", headers={"User-Agent": "FootballStats-educational/1.0"})
        r.raise_for_status()
        value = r.json()
        if not isinstance(value, list):
            raise ValueError("StatsBomb: expected a JSON array")
        return value


async def competitions():
    now = time.monotonic()
    if _CATALOG_CACHE['data'] is not None and now - _CATALOG_CACHE['at'] < 43200:
        return _CATALOG_CACHE['data']
    try:
        data = await fetch_json('competitions.json')
        good = [row for row in data if isinstance(row, dict) and isinstance(row.get('competition_id'), int)
                and isinstance(row.get('season_id'), int)]
        _CATALOG_CACHE.update(data=good, at=now)
        return good
    except (httpx.HTTPError, ValueError):
        if _CATALOG_CACHE['data'] is not None:
            return _CATALOG_CACHE['data']
        raise


async def matches(competition_id: int, season_id: int):
    key = (competition_id, season_id)
    cached = _MATCH_CACHE.get(key)
    if cached and time.monotonic() - cached[0] < 21600:
        return cached[1]
    payload = await fetch_json(f'matches/{int(competition_id)}/{int(season_id)}.json')
    clean = [m for m in payload if isinstance(m, dict) and isinstance(m.get('match_id'), int)]
    _MATCH_CACHE[key] = (time.monotonic(), clean)
    return clean


def parse_events(events):
    """Compute *verified event-derived* stats for all players who took the pitch.

    `Starting XI` includes the actual starters; `Substitution` contains a
    replacement. Bench players who never played are not counted. Minutes and
    pass accuracy intentionally NOT inferred from event logs.
    """
    players = {}

    def ensure(ref, team=''):
        if not isinstance(ref, dict) or not isinstance(ref.get('id'), int):
            return None
        pid = ref['id']
        item = players.setdefault(pid, {
            'player_id': pid, 'player_name': ref.get('name') or f'Player {pid}',
            'team_name': team, 'matches': 1, 'goals': 0,
            'assists': 0, 'shots': 0,
        })
        if team and not item['team_name']:
            item['team_name'] = team
        return item

    for e in events:
        kind = (e.get('type') or {}).get('name')
        team = (e.get('team') or {}).get('name') or ''
        if kind == 'Starting XI':
            for lineup in ((e.get('tactics') or {}).get('lineup') or []):
                ensure(lineup.get('player'), team)
        elif kind == 'Substitution':
            ensure((e.get('substitution') or {}).get('replacement'), team)

    # No starters means the match cannot be safely marked as successfully
    # imported: it would yield false zeros for every player.
    if not players:
        raise ValueError('В событиях матча нет состава: безопасно посчитать матчи невозможно')

    for e in events:
        # StatsBomb period 5 is a penalty shootout; these shots/goals must NOT
        # be included in standard competition goal and shot totals.
        if e.get('period') == 5:
            continue
        kind = (e.get('type') or {}).get('name')
        team = (e.get('team') or {}).get('name') or ''
        ref = e.get('player')
        pid = ref.get('id') if isinstance(ref, dict) else None
        if pid not in players:
            continue  # never count an event of an unconfirmed participant
        player = players[pid]
        if kind == 'Shot':
            player['shots'] += 1
            if ((e.get('shot') or {}).get('outcome') or {}).get('name') == 'Goal':
                player['goals'] += 1
        elif kind == 'Pass' and (e.get('pass') or {}).get('goal_assist') is True:
            player['assists'] += 1
    return list(players.values())


def imported_match_ids(competition_id: int, season_id: int):
    with db_session() as db:
        ids = db.execute('SELECT match_id FROM sb_matches WHERE competition_id=? AND season_id=?',
                         (competition_id, season_id)).fetchall()
        return {r['match_id'] for r in ids}


def save_match(competition, match, published_matches, stats):
    cid, sid, mid = int(competition['competition_id']), int(competition['season_id']), int(match['match_id'])
    home = (match.get('home_team') or {}).get('home_team_name') or ''
    away = (match.get('away_team') or {}).get('away_team_name') or ''
    now = datetime.now(timezone.utc).isoformat(timespec='seconds')
    with db_session() as db:
        db.execute('''INSERT INTO sb_competitions VALUES (?,?,?,?,?,?)
            ON CONFLICT(competition_id,season_id) DO UPDATE SET
            name=excluded.name, season_name=excluded.season_name,
            published_matches=excluded.published_matches, updated_at=excluded.updated_at''',
            (cid, sid, competition['competition_name'], competition['season_name'], published_matches, now))
        db.execute('''INSERT INTO sb_matches VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(match_id) DO UPDATE SET updated_at=excluded.updated_at''',
            (mid, cid, sid, match.get('match_date') or '', home, away, now))
        db.execute('DELETE FROM sb_player_match WHERE match_id=?', (mid,))
        db.executemany('''INSERT INTO sb_player_match
            (match_id,player_id,player_name,team_name,matches,goals,assists,shots)
            VALUES (?,?,?,?,?,?,?,?)''', [
            (mid, p['player_id'], p['player_name'], p['team_name'], p['matches'], p['goals'], p['assists'], p['shots'])
            for p in stats
        ])


async def import_next(competition_id, season_id, batch_size=4):
    competition = next((r for r in await competitions()
                        if r['competition_id'] == competition_id and r['season_id'] == season_id), None)
    if not competition:
        raise ValueError('Пары турнир/сезон нет в официальном открытом каталоге')
    match_list = await matches(competition_id, season_id)
    done = imported_match_ids(competition_id, season_id)
    todo = [m for m in match_list if m['match_id'] not in done][:min(max(int(batch_size), 1), 5)]
    if not todo:
        return {'loaded': 0, 'failures': [], 'total': len(match_list), 'remaining': 0}

    semaphore = asyncio.Semaphore(2)

    async def load_one(m):
        async with semaphore:
            try:
                events = await fetch_json(f"events/{int(m['match_id'])}.json")
                parsed = parse_events(events)
                save_match(competition, m, len(match_list), parsed)
                return (True, None)
            except (httpx.HTTPError, ValueError, sqlite3.Error) as exc:
                return (False, f"Матч {m['match_id']}: {str(exc)[:140]}")

    responses = await asyncio.gather(*(load_one(m) for m in todo))
    failures = [err for success, err in responses if not success]
    completed = len(imported_match_ids(competition_id, season_id))
    return {'loaded': sum(1 for success, _ in responses if success), 'failures': failures,
            'total': len(match_list), 'remaining': max(0, len(match_list) - completed)}


def tournament_status(competition_id: int, season_id: int):
    with db_session() as db:
        row = db.execute('SELECT * FROM sb_competitions WHERE competition_id=? AND season_id=?',
                         (competition_id, season_id)).fetchone()
        loaded = db.execute('SELECT COUNT(*) n FROM sb_matches WHERE competition_id=? AND season_id=?',
                            (competition_id, season_id)).fetchone()['n']
    return {'loaded': loaded, 'total': row['published_matches'] if row else 0,
            'updated_at': row['updated_at'] if row else None}


def find_players(q, limit=75):
    if not q or len(q.strip()) < 2:
        return []
    # do not wildcard-scan the raw SQL using user-supplied % characters
    q_norm = ascii_name(q)
    with db_session() as db:
        rows = db.execute('''SELECT p.player_id, p.player_name, COUNT(DISTINCT p.match_id) appearances
          FROM sb_player_match p GROUP BY p.player_id, p.player_name''').fetchall()
    return [dict(r) for r in rows if q_norm in ascii_name(r['player_name'])][:limit]


def player_tournaments(player_id: int):
    with db_session() as db:
        rows = db.execute('''SELECT c.competition_id, c.season_id, c.name, c.season_name,
          c.published_matches total, c.updated_at,
          COUNT(DISTINCT m.match_id) loaded,
          SUM(p.matches) matches, SUM(p.goals) goals,
          SUM(p.assists) assists, SUM(p.shots) shots,
          MAX(p.player_name) player_name, MAX(p.team_name) team_name
          FROM sb_player_match p
          JOIN sb_matches m ON m.match_id=p.match_id
          JOIN sb_competitions c ON c.competition_id=m.competition_id AND c.season_id=m.season_id
          WHERE p.player_id=? GROUP BY c.competition_id,c.season_id
          ORDER BY c.season_name DESC, c.name ASC''', (player_id,)).fetchall()
    output = []
    for row in rows:
        entry = dict(row)
        entry['loaded'] = tournament_status(entry['competition_id'], entry['season_id'])['loaded']
        output.append(entry)
    return output


def _statsbomb_name_match(name: str):
    """Only unique exact normalized names can be merged with other vendors."""
    wanted = ascii_name(name)
    if not wanted:
        return None
    with db_session() as db:
        rows = db.execute('SELECT DISTINCT player_id,player_name FROM sb_player_match').fetchall()
    ids = {r['player_id'] for r in rows if ascii_name(r['player_name']) == wanted}
    return next(iter(ids)) if len(ids) == 1 else None


def records_for_external_player(name: str, season: int):
    pid = _statsbomb_name_match(name)
    if pid is None:
        return {}
    records = {}
    for row in player_tournaments(pid):
        if not row['season_name'].startswith(str(season)):
            continue
        status = tournament_status(row['competition_id'], row['season_id'])
        records[f"statsbomb:{row['competition_id']}:{row['season_id']}"] = {
            'key': f"statsbomb:{row['competition_id']}:{row['season_id']}",
            'name': row['name'],
            'provider': f"StatsBomb Open Data ({status['loaded']}/{status['total']} опубликованных матчей)",
            'stats': {'matches': row['matches'], 'goals': row['goals'],
                      'assists': row['assists'], 'minutes': None, 'shots': row['shots'], 'passes': None},
            'archive_note': 'Не гарантирует полный турнир: доступны только матчи, опубликованные StatsBomb.'
        }
    return records
