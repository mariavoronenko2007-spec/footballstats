"""Optional ESPN national-team match statistics, separate from club/archival data.

ESPN's site JSON endpoints are unofficial and may change. This adapter:
- only accepts finished men's senior internationals for the player's exact country;
- identifies players by normalized *full name* (never an archive ID);
- never guesses missing minutes/goals/assists;
- deduplicates match IDs and caches raw HTTP results and per-player snapshots;
- runs in a background thread, leaving the page/older records intact.
"""
from __future__ import annotations

import json
import re
import sqlite3
import subprocess
import threading
import time
import unicodedata
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import request_cache

BASE = "https://site.api.espn.com/apis/site/v2/sports/soccer"
ROOT = Path(__file__).resolve().parent
DB = ROOT / "data" / "espn_national_cache.sqlite3"
LOCK = threading.RLock()
ACTIVE = set()
FAILED = {}
SNAPSHOT_VERSION = 2
CACHE_SECONDS = 6 * 3600
MAX_MATCH_DETAILS = 50
# Senior men's national competitions only; not the club World Cup, U21, or women's matches.
GLOBAL_LEAGUES = ("fifa.friendly", "fifa.world", "fifa.worldq")
EUROPEAN_LEAGUES = ("uefa.nations", "uefa.euro", "uefa.euroq", "fifa.worldq.uefa")
AMERICAS_LEAGUES = ("conmebol.america", "fifa.worldq.conmebol", "fifa.worldq.concacaf")
AFRICA_LEAGUES = ("caf.nations", "caf.nations_qual", "fifa.worldq.caf")
ASIA_LEAGUES = ("afc.asian.cup", "fifa.worldq.afc")
REGIONAL = {
    "spain": "EU", "england": "EU", "france": "EU", "germany": "EU",
    "portugal": "EU", "italy": "EU", "netherlands": "EU", "croatia": "EU",
    "belgium": "EU", "switzerland": "EU", "serbia": "EU", "poland": "EU",
    "ukraine": "EU", "turkey": "EU", "turkiye": "EU", "austria": "EU",
    "denmark": "EU", "norway": "EU", "sweden": "EU", "scotland": "EU",
    "wales": "EU", "ireland": "EU", "northern ireland": "EU", "greece": "EU",
    "argentina": "AM", "brazil": "AM", "uruguay": "AM", "colombia": "AM",
    "chile": "AM", "mexico": "AM", "united states": "AM", "usa": "AM",
    "canada": "AM", "ecuador": "AM", "paraguay": "AM", "peru": "AM",
    "morocco": "AF", "senegal": "AF", "egypt": "AF", "nigeria": "AF",
    "algeria": "AF", "cameroon": "AF", "ghana": "AF", "tunisia": "AF",
    "japan": "AS", "south korea": "AS", "china": "AS", "australia": "AS",
    "iran": "AS", "saudi arabia": "AS", "qatar": "AS", "indonesia": "AS",
}
TITLES = {
    "fifa.friendly": "Товарищеские матчи сборной",
    "fifa.world": "Чемпионат мира",
    "fifa.worldq": "Отбор на чемпионат мира",
    "uefa.nations": "Лига наций УЕФА",
    "uefa.euro": "Чемпионат Европы",
    "uefa.euroq": "Отбор на чемпионат Европы",
    "fifa.worldq.uefa": "Отбор на чемпионат мира (Европа)",
    "conmebol.america": "Кубок Америки",
    "fifa.worldq.conmebol": "Отбор на чемпионат мира (Южная Америка)",
    "fifa.worldq.concacaf": "Отбор на чемпионат мира (КОНКАКАФ)",
    "caf.nations": "Кубок африканских наций",
    "caf.nations_qual": "Отбор на Кубок Африки",
    "fifa.worldq.caf": "Отбор на чемпионат мира (Африка)",
    "afc.asian.cup": "Кубок Азии",
    "fifa.worldq.afc": "Отбор на чемпионат мира (Азия)",
}


def norm(value):
    normalized = unicodedata.normalize("NFKD", str(value or ""))
    return re.sub(r"[^a-z0-9]+", " ", "".join(
        c for c in normalized if not unicodedata.combining(c)
    ).casefold()).strip()


def _request(league, resource, params=None, *, ttl=6 * 3600):
    if not re.fullmatch(r"[a-z0-9_.]+", league):
        raise ValueError("Invalid competition identifier")
    if not (resource == "scoreboard" or resource == "summary"):
        raise ValueError("Invalid ESPN resource")
    path = f"/{league}/{resource}"
    cached = request_cache.read("espn-national", path, params)
    if cached is not None:
        return cached
    url = f"{BASE}{path}"
    if params:
        url += "?" + urlencode(params)
    try:
        req = Request(url, headers={"Accept": "application/json", "User-Agent": "FootballStats-StudentProject/1.0"})
        with urlopen(req, timeout=12) as resp:
            data = json.load(resp)
        if not isinstance(data, dict):
            raise ValueError("ESPN response is not an object")
    except OSError:
        # Some macOS/VPN configurations resolve ESPN only through curl.
        # Use it as a bounded fallback, never via a shell or user-built command.
        try:
            result = subprocess.run(["curl", "-fsSL", "--max-time", "12", url],
                                    capture_output=True, text=True, timeout=16)
            if result.returncode != 0:
                raise OSError("ESPN not reachable")
            data = json.loads(result.stdout)
            if not isinstance(data, dict):
                raise ValueError("ESPN response is not an object")
        except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
            previous = request_cache.read("espn-national", path, params, stale=True)
            if previous is not None:
                return previous
            raise OSError("ESPN temporarily unavailable") from exc
    except ValueError:
        previous = request_cache.read("espn-national", path, params, stale=True)
        if previous is not None:
            return previous
        raise
    request_cache.write("espn-national", path, params, data, ttl)
    return data


def _months(start: date, end: date):
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        yield f"{year:04d}{month:02d}"
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)


def _leagues(country):
    region = REGIONAL.get(norm(country))
    regional = {"EU": EUROPEAN_LEAGUES, "AM": AMERICAS_LEAGUES,
                "AF": AFRICA_LEAGUES, "AS": ASIA_LEAGUES}.get(region, ())
    return tuple(dict.fromkeys(regional + GLOBAL_LEAGUES))


def _country_matches(country, event):
    # Compare against ESPN *team* identity, never the event's free-form title alone.
    for comp in event.get("competitions") or []:
        for side in comp.get("competitors") or []:
            team = side.get("team") or {}
            if norm(team.get("displayName") or team.get("name")) == norm(country):
                return True
    return False


def _finished(event):
    status = (event.get("status") or {}).get("type") or {}
    return status.get("completed") is True or status.get("state") == "post"


def _player_in_summary(summary, name, country):
    # rosters[].team must match the player's country; the bare list is not proof
    # which nation the player represented. Do not match just a surname.
    candidates = []
    for roster in summary.get("rosters") or []:
        if not isinstance(roster, dict):
            continue
        team = roster.get("team") or {}
        if norm(team.get("displayName") or team.get("name")) != norm(country):
            continue
        for entry in roster.get("roster") or roster.get("athletes") or roster.get("players") or []:
            if not isinstance(entry, dict):
                continue
            athlete = entry.get("athlete") or {}
            if norm(athlete.get("fullName") or athlete.get("displayName")) == norm(name):
                candidates.append(entry)
    return candidates[0] if len(candidates) == 1 else None


def _value(entry, key):
    for stat in entry.get("stats") or []:
        if stat.get("name") == key:
            value = stat.get("value")
            if value is None:
                value = stat.get("displayValue")
            try:
                if value is None or str(value).strip() in ("", "-", "—"):
                    return None
                f = float(value)
                return int(f) if f.is_integer() else None
            except (TypeError, ValueError):
                return None
    return None


def _match_stats(entry):
    appearances = _value(entry, "appearances")
    # Starting line-up is not sufficient if there's no appearance data and the
    # match could have been cancelled or the player did not enter the pitch.
    if appearances != 1:
        return None
    return {
        "matches": 1,
        "goals": _value(entry, "totalGoals"),
        "assists": _value(entry, "goalAssists"),
        "minutes": next((v for v in (_value(entry, k) for k in ("minutesPlayed", "minutes")) if v is not None), None),
        "yellow": _value(entry, "yellowCards"),
        "red": _value(entry, "redCards"),
    }


def _active_season(today):
    return today.year if today.month >= 7 else today.year - 1


def has_summer_world_cup(season):
    """A June/July men's World Cup is part of the preceding club season.

    The 2026 tournament belongs to 2025/26; the same rule accommodates
    scheduled future four-year editions without changing stored archives.
    """
    year = season + 1
    return year >= 2026 and (year - 2026) % 4 == 0


def _event_season(league, event_date):
    """Allocate July World Cup matches to the season that ended in June."""
    if league == "fifa.world" and event_date.month == 7:
        return event_date.year - 1
    return event_date.year if event_date.month >= 7 else event_date.year - 1


def _fetch(season, name, country, today=None):
    today = today or datetime.now(timezone.utc).date()
    start = date(season, 7, 1)
    normal_end = date(season + 1, 6, 30)
    end = min(today, normal_end)
    if end < start or not country or not name:
        return {"rows": [], "partial": True}
    by_league = {}
    encountered = set()
    missing = 0
    detail_count = 0
    # An archived season is normally left entirely to the historical source.
    # The sole exception is its June/July World Cup: ESPN provides match-level
    # evidence for that tournament, while existing archives are not rewritten.
    old_wc_only = season < _active_season(today)
    if old_wc_only and not has_summer_world_cup(season):
        return {"rows": [], "partial": True}
    leagues = ("fifa.world",) if old_wc_only else _leagues(country)
    for league in leagues:
        # WC 2026 ran into July. Extend the *previous* season through July;
        # July games are then explicitly filtered from the following season.
        league_end = min(today, date(season + 1, 7, 31)) if league == "fifa.world" else end
        league_start = max(start, date(season + 1, 6, 1)) if old_wc_only else start
        if league_start > league_end:
            continue
        for month in _months(league_start, league_end):
            try:
                period = date(int(month[:4]), int(month[4:6]), 1)
                ttl = 6 * 3600 if (period.year, period.month) == (today.year, today.month) else 2 * 86400
                scoreboard = _request(league, "scoreboard", {"dates": month, "limit": 500}, ttl=ttl)
            except (OSError, ValueError, KeyError, TypeError):
                missing += 1
                continue
            for event in (scoreboard.get("events") or []) if isinstance(scoreboard, dict) else []:
                if not isinstance(event, dict) or not _finished(event) or not _country_matches(country, event):
                    continue
                event_id = str(event.get("id") or "")
                if not event_id or event_id in encountered:
                    continue
                date_str = str(event.get("date") or "")
                try:
                    event_date = date.fromisoformat(date_str[:10])
                except ValueError:
                    continue
                if (not (league_start <= event_date <= league_end)
                        or _event_season(league, event_date) != season):
                    continue
                encountered.add(event_id)
                if detail_count >= MAX_MATCH_DETAILS:
                    missing += 1
                    continue
                detail_count += 1
                try:
                    summary = _request(league, "summary", {"event": event_id}, ttl=30 * 86400)
                    player = _player_in_summary(summary, name, country)
                    if player is None:
                        continue
                    stat = _match_stats(player)
                    if stat is not None:
                        by_league.setdefault(league, []).append(stat)
                except (OSError, ValueError, TypeError, KeyError):
                    missing += 1
                    continue
    rows = []
    for league, games in by_league.items():
        row = {
            "code": f"espn:{league}", "name": TITLES.get(league, league),
            "clubs": country, "national": True, "source": "ESPN",
            "matches_fetched": len(games), "complete_fetch": False,
        }
        for field in ("matches", "goals", "assists", "minutes", "yellow", "red"):
            values = [game.get(field) for game in games]
            row[field] = sum(values) if all(v is not None for v in values) else None
        # Per-match totals in this source are partial (league list and coverage
        # can change); never mark this as an exhaustive seasonal total.
        rows.append(row)
    return {"rows": rows, "partial": True, "errors": missing}


def _connect():
    DB.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB, timeout=10)
    con.execute("CREATE TABLE IF NOT EXISTS snapshots (player_id INTEGER, season INTEGER, updated REAL, version INTEGER, data TEXT, PRIMARY KEY(player_id,season))")
    return con


def snapshot(player_id, season):
    if not DB.exists():
        return None
    try:
        with LOCK, _connect() as con:
            found = con.execute("SELECT updated,version,data FROM snapshots WHERE player_id=? AND season=?", (player_id, season)).fetchone()
        if found and found[1] == SNAPSHOT_VERSION:
            result = json.loads(found[2])
            result["fresh"] = time.time() - found[0] < CACHE_SECONDS
            return result
    except (sqlite3.Error, ValueError, TypeError, OSError):
        pass
    return None


def _store(player_id, season, result):
    with LOCK, _connect() as con:
        con.execute("INSERT OR REPLACE INTO snapshots VALUES(?,?,?,?,?)", (player_id, season, time.time(), SNAPSHOT_VERSION, json.dumps(result, ensure_ascii=False)))


def _worker(player_id, season, name, country):
    key = (player_id, season)
    try:
        data = _fetch(season, name, country)
        _store(player_id, season, data)
        with LOCK:
            FAILED.pop(key, None)
    except Exception as exc:
        with LOCK:
            FAILED[key] = (time.time(), type(exc).__name__)
    finally:
        with LOCK:
            ACTIVE.discard(key)


def request_refresh(player_id, season, name, country):
    if not name or not country or norm(country) not in REGIONAL:
        return "not_configured"
    old = snapshot(player_id, season)
    if old and old["fresh"]:
        return "ready"
    key = (player_id, season)
    with LOCK:
        if key in ACTIVE:
            return "updating"
        failed = FAILED.get(key)
        if failed and time.time() - failed[0] < 15 * 60:
            return "temporarily_unavailable"
        if len(ACTIVE) >= 2:
            return "queued"
        ACTIVE.add(key)
    threading.Thread(target=_worker, args=(player_id, season, name, country), daemon=True, name=f"espn-{player_id}-{season}").start()
    return "updating"
