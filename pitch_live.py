"""Optional *free-key* current-season data adapter for PitchAPI.

This is an explicitly bounded, on-demand, server-side cache, not a promise of
complete league coverage. Only exactly identified players on exactly matched
clubs are used. The historical database remains usable without this key.

Public API schema: https://pitchapi.dev/ ; network is not mocked for production.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import unicodedata
import re
import request_cache

BASE = "https://api.pitchapi.dev"
ROOT = Path(__file__).resolve().parent
DB = ROOT / "data" / "pitch_cache.sqlite3"
LOCK = threading.RLock()
ACTIVE: set[tuple[int, int]] = set()
FAILED: dict[tuple[int, int], tuple[float, str]] = {}
# A refresh every six hours is enough for newly finished matches, without
# re-reading all the same match details on every page visit.
CACHE_SECONDS = 6 * 3600
# Invalidate previously computed empty season snapshots after fixing club matching.
# Keep both existing SQLite files intact, simply ignore old snapshot payloads.
SNAPSHOT_VERSION = 3


def current_season_start():
    """Start year of the active European season (July–June)."""
    now = datetime.now(timezone.utc)
    return now.year if now.month >= 7 else now.year - 1


MAX_MATCHES_PER_LEAGUE = 65
MAX_LEAGUES_PER_PLAYER = 5


def key_available():
    return bool(os.environ.get("PITCH_API_KEY", "").strip())


def norm(name):
    name = unicodedata.normalize("NFKD", str(name or ""))
    name = "".join(c for c in name if not unicodedata.combining(c)).casefold()
    return re.sub(r"[^a-z0-9]+", " ", name).strip()


def _request(path, params=None):
    """Fetch PitchAPI once per cache period; reuse match data across players."""
    key = os.environ.get("PITCH_API_KEY", "").strip()
    if not key:
        raise RuntimeError("Бесплатный ключ PitchAPI не настроен")
    if not path.startswith("/v1/"):
        raise ValueError("Недопустимый адрес поставщика")
    # Completed match player stats stay stable. League fixtures change during
    # the season; refresh them more frequently. A historic season can be cached
    # substantially longer without touching existing historical databases.
    if re.fullmatch(r"/v1/matches/[^/]+/players", path):
        ttl = 30 * 86400
    elif path == "/v1/leagues":
        ttl = 86400
    elif path.endswith("/matches"):
        try:
            start_year = int(str((params or {}).get("season", ""))[:4])
            now = datetime.now(timezone.utc)
            active = now.year if now.month >= 7 else now.year - 1
            ttl = 30 * 86400 if start_year < active else 6 * 3600
        except (ValueError, TypeError):
            ttl = 6 * 3600
    elif re.fullmatch(r"/v1/players/[^/]+", path):
        ttl = 7 * 86400
    else:
        ttl = 12 * 3600
    cached = request_cache.read("pitch", path, params)
    if cached is not None:
        return cached
    url = BASE + path
    if params:
        url += "?" + urlencode(params)
    req = Request(
        url,
        headers={
            "X-API-KEY": key,
            "Accept": "application/json",
            "User-Agent": "FootballStats-StudentProject/1.0",
        },
    )
    try:
        with urlopen(req, timeout=12) as response:
            payload = json.load(response)
        if (
            not isinstance(payload, dict)
            or "data" not in payload
            or payload.get("error")
        ):
            raise ValueError("PitchAPI вернул ответ без корректного поля data")
        data = payload["data"]
        if data is None:
            raise ValueError("PitchAPI вернул пустые данные")
    except (OSError, ValueError):
        old = request_cache.read("pitch", path, params, stale=True)
        if old is not None:
            return old
        raise
    request_cache.write("pitch", path, params, data, ttl)
    return data


def _init_db():
    DB.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB) as con:
        con.execute("""CREATE TABLE IF NOT EXISTS snapshots (
            player_id INTEGER, season INTEGER, updated REAL NOT NULL,
            data TEXT NOT NULL, PRIMARY KEY(player_id,season))""")


def snapshot(pid, season):
    if not DB.exists():
        return None
    try:
        with sqlite3.connect(DB) as con:
            found = con.execute(
                "SELECT updated,data FROM snapshots WHERE player_id=? AND season=?",
                (pid, season),
            ).fetchone()
        if found:
            data = json.loads(found[1])
            if data.get("schema_version") != SNAPSHOT_VERSION:
                return None
            data["checked_utc"] = datetime.fromtimestamp(
                found[0], timezone.utc
            ).strftime("%Y-%m-%d %H:%M UTC")
            data["fresh"] = time.time() - found[0] < CACHE_SECONDS
            return data
    except (sqlite3.Error, ValueError, OSError):
        return None
    return None


def _store(pid, season, result):
    result = {**result, "schema_version": SNAPSHOT_VERSION}
    _init_db()
    with sqlite3.connect(DB) as con:
        con.execute(
            "INSERT OR REPLACE INTO snapshots VALUES (?,?,?,?)",
            (pid, season, time.time(), json.dumps(result, ensure_ascii=False)),
        )


def stats_for_player(response):
    """PitchAPI stat keys are stable; visible captions are not."""
    stats = {}
    for group in response.get("stats") or []:
        for rec in (group.get("stats") or {}).values():
            if not isinstance(rec, dict):
                continue
            name = rec.get("key")
            value = rec.get("stat") or {}
            if name and value.get("type") in ("integer", "double"):
                try:
                    stats[name] = float(value["value"])
                except (TypeError, ValueError, KeyError):
                    continue
    result = {}
    for field, aliases in {
        "goals": ["goals"],
        "assists": ["assists"],
        "shots": ["total_shots"],
        "minutes": ["minutes_played", "minutes"],
        "saves": ["saves"],
    }.items():
        val = next((stats[k] for k in aliases if k in stats), None)
        result[field] = int(val) if val is not None else None
    return result


def _name_candidate(short, full):
    short = norm(short)
    full = norm(full)
    if short == full:
        return True
    bits = short.split()
    name = full.split()
    return (
        len(bits) == 2
        and len(name) >= 2
        and len(bits[0]) == 1
        and bits[0] == name[0][0]
        and bits[1] == name[-1]
    )


def _league_aliases(rows):
    names = {norm(row.get("name")) for row in rows if not row.get("national")}
    codes = {str(row.get("code", "")).upper() for row in rows}
    alias = {
        "GB1": ("premier league",),
        "ES1": ("la liga", "laliga"),
        "L1": ("bundesliga",),
        "IT1": ("serie a",),
        "FR1": ("ligue 1",),
        "RU1": ("russian premier league", "premier liga"),
        "MLS1": ("major league soccer", "mls"),
        "CL": ("uefa champions league", "champions league"),
        "EL": ("uefa europa league", "europa league"),
        "RUP": ("russian cup",),
        "ECL": ("uefa conference league", "conference league"),
    }
    for code, entries in alias.items():
        if code in codes:
            names.update(entries)
    return names


def _fetch(pid, season, full_name, club, competition_rows):
    if not club or norm(club) in ("retired", "without club", "unattached", ""):
        return {"rows": [], "note": "Текущий клуб не подтверждён", "partial": True}
    catalogue = _request("/v1/leagues")
    leagues = catalogue.get("leagues", []) if isinstance(catalogue, dict) else []
    known = _league_aliases(competition_rows)
    club_name = _club_key(club)
    target_season = f"{season}/{season+1}"
    chosen = [
        item
        for item in leagues
        if norm(item.get("name")) in known
        and (
            target_season in item.get("seasons", [])
            or str(season) in item.get("seasons", [])
        )
    ]
    result_rows = []
    errors = []
    for league in chosen[:MAX_LEAGUES_PER_PLAYER]:
        league_id = league.get("id")
        if not league_id:
            continue
        season_str = (
            target_season if target_season in league.get("seasons", []) else str(season)
        )
        data = _request(f"/v1/leagues/{league_id}/matches", {"season": season_str})
        fixtures = data.get("matches", []) if isinstance(data, dict) else []
        finished = [
            m
            for m in fixtures
            if str(m.get("status", "")).lower() == "finished"
            and club_name
            in {
                _club_key((m.get("home_team") or {}).get("name")),
                _club_key((m.get("away_team") or {}).get("name")),
            }
        ]
        if not finished:
            continue
        covered = len(finished) <= MAX_MATCHES_PER_LEAGUE
        matches = finished[:MAX_MATCHES_PER_LEAGUE]
        mapped_id = None
        totals = {"matches": 0, "goals": 0, "assists": 0, "shots": 0, "minutes": 0,
                  "saves": 0, "clean_sheets": 0}
        known_fields = {k: True for k in totals if k != "matches"}
        fetched = 0
        for match in matches:
            try:
                entries = _request(f"/v1/matches/{match['id']}/players")
                if not isinstance(entries, list):
                    raise ValueError("Статистика матча не является списком")
                fetched += 1
                team_obj = (
                    (match.get("home_team") or {})
                    if _club_key((match.get("home_team") or {}).get("name"))
                    == club_name
                    else (match.get("away_team") or {})
                )
                team_id = team_obj.get("id")
                candidates = [
                    r
                    for r in entries
                    if r.get("team_id") == team_id
                    and _name_candidate((r.get("player") or {}).get("name"), full_name)
                ]
                if mapped_id:
                    candidates = [
                        r
                        for r in entries
                        if (r.get("player") or {}).get("id") == mapped_id
                        and r.get("team_id") == team_id
                    ]
                if len(candidates) != 1:
                    continue
                candidate = candidates[0]
                candidate_id = (candidate.get("player") or {}).get("id")
                if mapped_id is None:
                    if not candidate_id:
                        continue
                    identity = _request(f"/v1/players/{candidate_id}")
                    if not isinstance(identity, dict) or norm(
                        identity.get("name")
                    ) != norm(full_name):
                        continue
                    mapped_id = candidate_id
                # Players can appear in the participant list with stats=[] even
                # if they did not feature. These must NOT count as appearances.
                if not candidate.get("stats"):
                    continue
                metrics = stats_for_player(candidate)
                if metrics["minutes"] is None:
                    # In this endpoint a played match should have minutes in
                    # top_stats. Missing minutes is not proof of an appearance.
                    continue
                totals["matches"] += 1
                for field in ("goals", "assists", "minutes", "shots", "saves"):
                    if metrics[field] is None:
                        known_fields[field] = False
                    else:
                        totals[field] += metrics[field]
                # Conservative full-match clean sheet: a keeper must have played
                # at least 90 minutes and his team must have conceded no goals.
                # Substituted keepers / unknown scores are not counted as zero.
                home_team = _club_key((match.get("home_team") or {}).get("name")) == club_name
                conceded = match.get("score_away" if home_team else "score_home")
                if metrics["minutes"] is None or metrics["minutes"] < 90 or conceded is None:
                    known_fields["clean_sheets"] = False
                else:
                    try:
                        totals["clean_sheets"] += int(int(conceded) == 0)
                    except (ValueError, TypeError):
                        known_fields["clean_sheets"] = False
            except (OSError, ValueError, KeyError, RuntimeError) as exc:
                covered = False
                errors.append(type(exc).__name__)
        if not fetched or not mapped_id or totals["matches"] == 0:
            continue
        for field, present in known_fields.items():
            if not present or not (covered and fetched == len(finished)) and field in ("saves", "clean_sheets"):
                totals[field] = None
        result_rows.append(
            {
                "code": f"pitch:{league_id}",
                "name": league.get("name") or "Лига",
                "clubs": club,
                "national": False,
                **totals,
                "yellow": None,
                "red": None,
                "source": "PitchAPI",
                "matches_fetched": fetched,
                "matches_expected": len(finished),
                "complete_fetch": covered and fetched == len(finished),
            }
        )
    return {
        "rows": result_rows,
        "note": (
            "Есть ошибки получения отдельных матчей"
            if errors
            else "Доступность соревнований ограничена привязкой к известному клубу"
        ),
        "partial": not result_rows
        or len(chosen) > MAX_LEAGUES_PER_PLAYER
        or any(not r["complete_fetch"] for r in result_rows),
    }


def _worker(pid, season, full_name, club, competition_rows):
    try:
        result = _fetch(pid, season, full_name, club, competition_rows)
        _store(pid, season, result)
        with LOCK:
            FAILED.pop((pid, season), None)
    except Exception as exc:
        # No API keys, URLs, or entire exception objects exposed to visitors.
        with LOCK:
            FAILED[(pid, season)] = (time.time(), type(exc).__name__)
    finally:
        with LOCK:
            ACTIVE.discard((pid, season))


# Optional shirt numbers for the overview. This is separate from season totals:
# never read or modify historical records, snapshots, or match aggregations.
_NUMBER_LOCK = threading.RLock()
_NUMBER_PENDING = set()
_NUMBER_FAILED = {}


def _club_key(name):
    """Normalize ordinary FC/CF naming differences without guessing clubs."""
    words = norm(name).split()
    if words and words[0] in {"fc", "cf", "afc", "ac", "sc"}:
        words = words[1:]
    if words and words[-1] in {"fc", "cf", "afc"}:
        words = words[:-1]
    return " ".join(words)


def _find_shirt_number(full_name, club, competition_rows):
    """Match a player by exact team and full name before accepting a shirt number.

    Limit the lookup to a few recent finished club fixtures, and reuse the shared
    on-disk PitchAPI HTTP cache for every request.
    """
    if not full_name or not club:
        return None
    known = _league_aliases(competition_rows)
    if not known:
        return None
    catalogue = _request("/v1/leagues")
    leagues = catalogue.get("leagues", []) if isinstance(catalogue, dict) else []
    now = datetime.now(timezone.utc)
    season_year = now.year if now.month >= 7 else now.year - 1
    current_season = f"{season_year}/{season_year + 1}"
    matches = [
        league
        for league in leagues
        if norm(league.get("name")) in known
        and (
            current_season in league.get("seasons", [])
            or str(season_year) in league.get("seasons", [])
        )
    ]
    # Domestic leagues before cups to avoid unnecessary calls.
    domestic = {
        "premier league",
        "laliga",
        "la liga",
        "serie a",
        "bundesliga",
        "ligue 1",
    }
    matches.sort(key=lambda league: norm(league.get("name")) not in domestic)
    for league in matches[:2]:
        league_id = league.get("id")
        if not league_id:
            continue
        season = (
            current_season
            if current_season in league.get("seasons", [])
            else str(season_year)
        )
        schedule = _request(f"/v1/leagues/{league_id}/matches", {"season": season})
        fixtures = schedule.get("matches", []) if isinstance(schedule, dict) else []
        completed = [
            match
            for match in fixtures
            if str(match.get("status", "")).casefold() == "finished"
            and _club_key(club)
            in {
                _club_key((match.get("home_team") or {}).get("name")),
                _club_key((match.get("away_team") or {}).get("name")),
            }
        ]
        completed.sort(key=lambda match: str(match.get("time_utc", "")), reverse=True)
        for match in completed[:3]:
            home = match.get("home_team") or {}
            away = match.get("away_team") or {}
            team_id = (
                home if _club_key(home.get("name")) == _club_key(club) else away
            ).get("id")
            if not team_id or not match.get("id"):
                continue
            participants = _request(f"/v1/matches/{match['id']}/players")
            if not isinstance(participants, list):
                continue
            candidates = [
                entry
                for entry in participants
                if entry.get("team_id") == team_id
                and _name_candidate((entry.get("player") or {}).get("name"), full_name)
            ]
            if len(candidates) != 1:
                continue
            api_id = (candidates[0].get("player") or {}).get("id")
            if not api_id:
                continue
            profile = _request(f"/v1/players/{api_id}")
            if not isinstance(profile, dict) or norm(profile.get("name")) != norm(
                full_name
            ):
                continue
            number = profile.get("shirt_number")
            if number is not None and str(number).strip().isdigit():
                return str(number).strip()
    return None


def _shirt_number_worker(key, path, params, full_name, club, competition_rows):
    try:
        number = _find_shirt_number(full_name, club, competition_rows)
        # A missing number is not zero. Cache unsuccessful searches for 6 hours,
        # so repeatedly opening a profile does not repeatedly spend API quota.
        request_cache.write(
            "footballstats-shirt",
            path,
            params,
            {"number": number},
            7 * 86400 if number else 6 * 3600,
        )
        with _NUMBER_LOCK:
            _NUMBER_FAILED.pop(key, None)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError):
        # A provider failure should not be mistaken for a missing player.
        with _NUMBER_LOCK:
            _NUMBER_FAILED[key] = time.time()
    finally:
        with _NUMBER_LOCK:
            _NUMBER_PENDING.discard(key)


def cached_shirt_number(pid, full_name, club, competition_rows):
    """Return a cached shirt number; refresh in background if missing.

    Never delays the footballer profile page or touches historical statistics.
    Refresh the page later to see the newly fetched number.
    """
    if not key_available() or not club or not full_name or not competition_rows:
        return None
    params = {"name": norm(full_name), "club": norm(club)}
    path = f"/players/{pid}"
    cached = request_cache.read("footballstats-shirt", path, params)
    if isinstance(cached, dict):
        return cached.get("number")
    key = (str(pid), params["name"], params["club"])
    with _NUMBER_LOCK:
        if key in _NUMBER_PENDING:
            return None
        if key in _NUMBER_FAILED and time.time() - _NUMBER_FAILED[key] < 900:
            return None
        _NUMBER_PENDING.add(key)
    threading.Thread(
        target=_shirt_number_worker,
        args=(key, path, params, full_name, club, list(competition_rows)),
        daemon=True,
        name=f"shirt-number-{pid}",
    ).start()
    return None


def request_refresh(pid, season, name, club, rows):
    if not key_available():
        return "not_configured"
    state = snapshot(pid, season)
    if state and state.get("fresh"):
        return "ready"
    key = (pid, season)
    with LOCK:
        if key in ACTIVE:
            return "updating"
        previous = FAILED.get(key)
        if previous and time.time() - previous[0] < 15 * 60:
            return "temporarily_unavailable"
        if len(ACTIVE) >= 2:
            return "queued"
        ACTIVE.add(key)
    threading.Thread(
        target=_worker,
        args=(pid, season, name, club, list(rows)),
        daemon=True,
        name=f"pitch-{pid}-{season}",
    ).start()
    return "updating"
