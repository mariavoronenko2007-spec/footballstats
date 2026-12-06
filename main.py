"""FootballStats: player search, profiles and comparison from available sources.

Historical archives work without credentials; configured APIs may add current data.
Statistics are calculated in the existing source-specific functions below.
"""

import os
import csv
import io
import time
from pathlib import Path
from datetime import datetime, timezone
from functools import lru_cache
import unicodedata
import re
import logging
import hashlib
import json
from difflib import SequenceMatcher
from urllib.parse import urlencode

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from league_store import (
    save_import,
    cached_player_rows,
)
import statsbomb_data as sb
import historical_archive as ha
import season_datalake as sd
import pitch_live as pitch
import espn_national as national
import wiki_honours as wiki
import request_cache
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")
API_KEY = os.getenv("FOOTBALL_API_KEY", "").strip()
API_URL = "https://v3.football.api-sports.io"
SPORTSDB_URL = "https://www.thesportsdb.com/api/v1/json/123"
ASA_URL = "https://app.americansocceranalysis.com/api/v1"
WIKIDATA_URL = "https://www.wikidata.org/w/api.php"
logger = logging.getLogger("footballstats")
app = FastAPI(title="FootballStats", docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=ROOT / "static"), name="static")
templates = Jinja2Templates(directory=ROOT / "templates")

# Служебные интерфейсы недоступны посетителям сайта.
# Методы импорта, кэш и функции подготовки статистики не изменены.
_TECHNICAL_PATHS = {
    "/data-status", "/archive-status", "/archive-quality",
    "/coverage.json", "/sources-status",
}
_TECHNICAL_PREFIXES = ("/coverage", "/open-data")


@app.middleware("http")
async def hide_technical_pages(request: Request, call_next):
    path = request.url.path.rstrip("/") or "/"
    if path in _TECHNICAL_PATHS or any(
        path == prefix or path.startswith(prefix + "/")
        for prefix in _TECHNICAL_PREFIXES
    ):
        return HTMLResponse("Страница не найдена", status_code=404)
    return await call_next(request)


def mode():
    return "live" if API_KEY else "archive"


def view(request, template, **data):
    return templates.TemplateResponse(
        request=request,
        name=template,
        context={"mode": mode(), "request": request, **data},
    )


async def api_get(path, params):
    payload = await _cached_football_payload(path, params, timeout=15)
    return payload.get("response", [])


async def _cached_football_payload(path, params, timeout=20):
    """Cache successful API-Football responses, including pagination metadata."""
    if not API_KEY:
        raise HTTPException(503, "API key is not configured")
    params = dict(params or {})
    cached = request_cache.read("api-football", path, params)
    if cached is not None:
        return cached
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.get(
                f"{API_URL}/{path}", params=params, headers={"x-apisports-key": API_KEY}
            )
            resp.raise_for_status()
            payload = resp.json()
        if not isinstance(payload, dict) or payload.get("errors"):
            raise ValueError("API-Football: ошибка или ограничение тарифа")
    except (httpx.HTTPError, ValueError) as exc:
        stale = request_cache.read("api-football", path, params, stale=True)
        if stale is not None:
            return stale
        raise HTTPException(
            502, "Футбольный API временно недоступен или ограничен тарифом"
        ) from exc
    now = datetime.now(timezone.utc)
    active = now.year if now.month >= 7 else now.year - 1
    try:
        season = int(params.get("season", active))
    except (TypeError, ValueError):
        season = active
    ttl = 30 * 86400 if season < active else 12 * 3600
    if path in ("trophies", "players/profiles", "players/seasons"):
        ttl = 7 * 86400
    request_cache.write("api-football", path, params, payload, ttl)
    return payload


# Team honours are optional auxiliary data. Never mix IDs from different APIs.
# Cache successful and empty lookups to avoid exhausting public-provider quotas.
_TROPHY_CACHE = {}
_TROPHY_CACHE_TTL = 86400


def _team_honours(rows, *, provider):
    result = []
    seen = set()
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        if provider == "API-Football":
            # A trophy with place=Runner-up is not a trophy won.
            if (row.get("place") or "").casefold() not in {"winner", "winners"}:
                continue
            title, year = row.get("league"), row.get("season")
            team = row.get("country") or ""
        else:
            title, year = row.get("strHonour"), row.get("strSeason")
            team = row.get("strTeam") or ""
        if not title:
            continue
        year = str(year or "").strip()
        key = (str(title).casefold(), year, str(team).casefold())
        if key in seen:
            continue
        seen.add(key)
        result.append({"name": str(title), "year": year, "team": str(team)})
    # Years may be a season '2023-2024' or a calendar year.
    result.sort(
        key=lambda x: (
            int(x["year"][:4]) if x["year"][:4].isdigit() else -1,
            x["name"].casefold(),
            x["team"].casefold(),
        )
    )
    return result


async def sportsdb_team_trophies(name):
    """Fetch only when one unambiguous exact player match exists."""
    key = normalized_name(name)
    cached = _TROPHY_CACHE.get(key)
    if cached and time.monotonic() - cached[0] < _TROPHY_CACHE_TTL:
        return cached[1]
    search = await public_json(f"{SPORTSDB_URL}/searchplayers.php", {"p": name})
    candidates = [
        r
        for r in (search.get("player") or [])
        if isinstance(r, dict)
        and r.get("idPlayer")
        and normalized_name(r.get("strPlayer")) == key
        and (r.get("strSport") or "Soccer") == "Soccer"
    ]
    unique = {str(r["idPlayer"]): r for r in candidates}
    if len(unique) != 1:
        return [], "Не удалось однозначно подтвердить футболиста в источнике трофеев."
    pid = next(iter(unique))
    data = await public_json(f"{SPORTSDB_URL}/lookuphonours.php", {"id": pid})
    honours = data.get("honours")
    if not isinstance(honours, list):
        return [], "Источник не предоставил подтверждённые командные трофеи."
    result = (_team_honours(honours, provider="TheSportsDB"), "")
    _TROPHY_CACHE[key] = (time.monotonic(), result)
    return result


# API-Football free plan returns at most the first three pages of a league.
# Each page contains up to 20 players. A partial import is NEVER described as
# a complete roster. Sync is manual to protect the user's daily API quota.
LEAGUE_CATALOG = {
    140: "Ла Лига",
    39: "АПЛ",
    78: "Бундеслига",
    135: "Серия А",
    61: "Лига 1",
    253: "MLS",
    2: "Лига чемпионов",
    3: "Лига Европы",
    848: "Лига конференций",
}
FREE_PAGE_LIMIT = 3


async def api_page(path, params):
    """Fetch the full cached payload, retaining pagination metadata."""
    return await _cached_football_payload(path, params)


async def sync_league_pages(league, season, max_pages=FREE_PAGE_LIMIT):
    """Atomic and rate-conscious league-wide sync with recorded completeness."""
    if league not in LEAGUE_CATALOG or max_pages not in (1, 2, 3):
        raise HTTPException(400, "Неизвестный турнир или лимит страниц")
    imported = []
    total_pages = None
    pages_fetched = 0
    for page in range(1, max_pages + 1):
        payload = await api_page(
            "players", {"league": league, "season": season, "page": page}
        )
        paging = payload.get("paging") or {}
        try:
            current = int(paging.get("current", page))
            available = int(paging.get("total", 0))
        except (ValueError, TypeError):
            raise HTTPException(502, "API вернул неправильную пагинацию")
        if current != page or available < 0:
            raise HTTPException(502, "Страница ответа API не совпадает с запросом")
        if total_pages is not None and total_pages != available:
            raise HTTPException(502, "Число страниц изменилось во время загрузки")
        total_pages = available
        rows = payload.get("response")
        if not isinstance(rows, list):
            raise HTTPException(502, "API не вернул список игроков")
        imported.extend(rows)
        pages_fetched += 1
        if page >= total_pages or total_pages == 0:
            break
    count = save_import(
        league,
        season,
        LEAGUE_CATALOG[league],
        pages_fetched,
        total_pages or 0,
        imported,
    )
    return {
        "count": count,
        "pages_fetched": pages_fetched,
        "total_pages": total_pages or 0,
        "complete": pages_fetched >= (total_pages or 0),
    }


def from_api(row):
    p = row.get("player", {})
    st = row.get("statistics") or []
    current = st[0] if st else {}
    games = current.get("games") or {}
    team = current.get("team") or {}
    goals = current.get("goals") or {}
    shots = current.get("shots") or {}
    passes = current.get("passes") or {}
    return dict(
        id=p.get("id"),
        name=p.get("name") or "Без имени",
        firstname=p.get("firstname"),
        lastname=p.get("lastname"),
        age=p.get("age"),
        nationality=p.get("nationality") or "—",
        position=games.get("position") or "—",
        number=games.get("number"),
        club=team.get("name") or "—",
        photo=p.get("photo") or "",
        career=[],
        achievements=[],
        stats=dict(
            matches=games.get("appearences"),
            goals=goals.get("total"),
            assists=goals.get("assists"),
            minutes=games.get("minutes"),
            shots=shots.get("total"),
            passes=passes.get("accuracy"),
        ),
    )


def normalized_name(name):
    value = unicodedata.normalize("NFKD", name or "")
    return " ".join(
        re.findall(
            r"[a-z0-9]+",
            "".join(c for c in value if not unicodedata.combining(c)).casefold(),
        )
    )


async def public_json(url, params):
    try:
        async with httpx.AsyncClient(
            timeout=8,
            follow_redirects=True,
            headers={"User-Agent": "FootballStatsStudentProject/1.0 (educational)"},
        ) as client:
            r = await client.get(url, params=params)
            r.raise_for_status()
            return r.json()
    except (httpx.HTTPError, ValueError):
        return {}


def wikidata_date(claim, qualifier):
    try:
        value = claim.get("qualifiers", {}).get(qualifier, [])[0]["datavalue"]["value"][
            "time"
        ]
        return value[1:5]
    except (IndexError, KeyError, TypeError):
        return None


async def refresh_current_club(p):
    """A historical season's team must not be shown as today's club."""
    data = await public_json(f"{SPORTSDB_URL}/searchplayers.php", {"p": p["name"]})
    target = normalized_name(p["name"])
    candidates = data.get("player") or []
    found = next(
        (x for x in candidates if normalized_name(x.get("strPlayer")) == target), None
    )
    if found and found.get("strTeam"):
        p["club"] = found["strTeam"]
        return "TheSportsDB (клуб из профиля)"
    return None


async def extra_career(name):
    """Optional public-data enrichment; never fabricates season statistics."""
    result = {"career": [], "sources": [], "extra_note": ""}
    # TheSportsDB: free public player lookup, with no dependency on a secret key.
    sports = await public_json(f"{SPORTSDB_URL}/searchplayers.php", {"p": name})
    candidates = sports.get("player") or []
    target = normalized_name(name)
    matched = next(
        (x for x in candidates if normalized_name(x.get("strPlayer")) == target), None
    )
    if not matched:
        matched = next(
            (
                x
                for x in candidates
                if SequenceMatcher(
                    None, target, normalized_name(x.get("strPlayer"))
                ).ratio()
                >= 0.92
            ),
            None,
        )
    if matched:
        pid = matched.get("idPlayer")
        if pid:
            former = await public_json(
                f"{SPORTSDB_URL}/lookupformerteams.php", {"id": pid}
            )
            teams = former.get("formerteams") or []
            for t in teams:
                club = t.get("strFormerTeam") or t.get("strTeam")
                if club and club not in result["career"]:
                    result["career"].append(club)
            if result["career"]:
                result["sources"].append("TheSportsDB (предыдущие команды)")
    # Wikidata P54: membership of sports team; qualifiers P580/P582 may contain dates.
    search = await public_json(
        WIKIDATA_URL,
        {
            "action": "wbsearchentities",
            "search": name,
            "language": "en",
            "format": "json",
            "limit": 5,
        },
    )
    hits = search.get("search") or []
    hit = next((h for h in hits if normalized_name(h.get("label")) == target), None)
    if hit:
        entity = await public_json(
            WIKIDATA_URL,
            {
                "action": "wbgetentities",
                "ids": hit["id"],
                "props": "claims",
                "format": "json",
            },
        )
        claims = (entity.get("entities") or {}).get(hit["id"], {}).get("claims", {})
        memberships = []
        for claim in claims.get("P54", []):
            try:
                club_id = claim["mainsnak"]["datavalue"]["value"]["id"]
            except (KeyError, TypeError):
                continue
            memberships.append(
                (club_id, wikidata_date(claim, "P580"), wikidata_date(claim, "P582"))
            )
        if memberships:
            ids = list(dict.fromkeys(row[0] for row in memberships))[:40]
            labels_payload = await public_json(
                WIKIDATA_URL,
                {
                    "action": "wbgetentities",
                    "ids": "|".join(ids),
                    "props": "labels",
                    "languages": "ru|en",
                    "format": "json",
                },
            )
            labels = labels_payload.get("entities") or {}
            dated = []
            for club_id, start, end in memberships:
                entity_labels = labels.get(club_id, {}).get("labels", {})
                label = (entity_labels.get("ru") or entity_labels.get("en") or {}).get(
                    "value"
                )
                if label:
                    dates = (
                        f" ({start or '?'}–{end or 'н. в.'})" if start or end else ""
                    )
                    dated.append((start or "0000", label + dates))
            if dated:
                dated.sort(key=lambda row: row[0])
                # Prefer chronologically ordered Wikidata entries to unordered previous-club records.
                result["career"] = list(dict.fromkeys(label for _, label in dated))
                result["sources"].append("Wikidata (клубы и доступные даты)")
    if not result["career"]:
        result["extra_note"] = (
            "Дополнительные источники не предоставили подтверждённую историю клубов."
        )
    return result


# Historical, league-only seasonal data. Cached in memory for six hours;
# do not ship or redistribute the third-party dataset with the project.
UNDERSTAT_CSV = (
    "https://raw.githubusercontent.com/vibedatascience/"
    "understat_players_aggregated/main/understat_players_aggregated_2014_td.csv"
)
_understat_cache = {"loaded": 0.0, "rows": [], "error": ""}


def safe_number(value):
    try:
        return int(float(value))
    except (ValueError, TypeError):
        return None


async def understat_rows():
    """Load once and expose errors instead of silently hiding them."""
    if (
        _understat_cache["loaded"]
        and time.monotonic() - _understat_cache["loaded"] < 21600
    ):
        return _understat_cache["rows"]
    try:
        local_file = ROOT / "data" / "understat_players_aggregated_2014_td.csv"
        if local_file.exists():
            content = local_file.read_bytes()
        else:
            async with httpx.AsyncClient(timeout=45, follow_redirects=True) as client:
                response = await client.get(UNDERSTAT_CSV)
                response.raise_for_status()
                content = response.content
        rows = list(csv.DictReader(io.StringIO(content.decode("utf-8-sig"))))
        if not rows or not {"player_name", "year", "goals", "games"}.issubset(rows[0]):
            raise ValueError(
                "CSV не содержит ожидаемых колонок: "
                + str(list(rows[0]) if rows else [])
            )
        _understat_cache.update(loaded=time.monotonic(), rows=rows, error="")
        logger.info("Understat: загружено %d записей", len(rows))
    except (OSError, httpx.HTTPError, ValueError, UnicodeError) as exc:
        logger.warning("Understat CSV не загрузился: %s", exc)
        _understat_cache.update(loaded=time.monotonic(), rows=[], error=str(exc)[:220])
    return _understat_cache["rows"]


def match_understat_player(rows, name):
    """Match by provider ID where possible; resolve abbreviations only if unique.

    Never use surname alone, and never assign statistics if two different
    player IDs match the name (e.g. L. Martínez).
    """
    target = normalized_name(name)
    exact = [r for r in rows if normalized_name(r.get("player_name")) == target]
    if exact:
        return exact, ""
    tokens = target.split()
    if len(tokens) < 2:
        return [], "Для поиска требуется имя и фамилия. "
    first, last = tokens[0], tokens[-1]
    candidates = []
    for row in rows:
        parts = normalized_name(row.get("player_name")).split()
        if len(parts) < 2 or last not in parts[1:]:
            continue
        # A single-letter first name is the abbreviation commonly returned by
        # API-Football. A full first name must match exactly.
        if (len(first) == 1 and parts[0].startswith(first)) or parts[0] == first:
            candidates.append(row)
    ids = {row.get("id") for row in candidates if row.get("id")}
    if len(ids) == 1:
        return candidates, "Имя сопоставлено по уникальному ID в исторической базе. "
    return [], "Однозначное сопоставление футболиста не найдено. "


async def understat_season(player_name, season, tournament="all"):
    rows = await understat_rows()
    if not rows:
        reason = _understat_cache["error"] or "нет записей"
        return None, "Не удалось загрузить базу Understat: " + reason
    matches, match_note = match_understat_player(rows, player_name)
    ids = {r.get("id") for r in matches if r.get("id")}
    if len(ids) != 1:
        return (
            None,
            match_note
            + "В Understat не найден единственный ID для «"
            + player_name
            + "».",
        )
    pid = next(iter(ids))
    year_rows = [
        r for r in rows if r.get("id") == pid and safe_number(r.get("year")) == season
    ]
    if not year_rows:
        available = sorted(
            {
                safe_number(r.get("year"))
                for r in matches
                if safe_number(r.get("year")) is not None
            }
        )
        return (
            None,
            "Для этого сезона нет записи Understat. Доступные годы: "
            + (", ".join(map(str, available)) if available else "не найдены")
            + ".",
        )
    if tournament != "all":
        year_rows = [
            r for r in year_rows if (r.get("league") or "").strip() == tournament
        ]
        if not year_rows:
            return None, "Для выбранного чемпионата нет данных в этом сезоне."
    fields = {
        "matches": "games",
        "goals": "goals",
        "assists": "assists",
        "minutes": "time",
        "shots": "shots",
    }
    stats = {}
    for key, col in fields.items():
        values = [safe_number(r.get(col)) for r in year_rows]
        stats[key] = sum(values) if all(v is not None for v in values) else None
    stats["passes"] = None
    clubs = list(
        dict.fromkeys(
            (r.get("team_title") or "") for r in year_rows if r.get("team_title")
        )
    )
    leagues = list(
        dict.fromkeys((r.get("league") or "") for r in year_rows if r.get("league"))
    )
    note = (
        match_note
        + "Только национальные лиги Understat, без кубков, еврокубков и сборной."
    )
    if clubs:
        note += " Команды: " + ", ".join(clubs) + "."
    if leagues:
        note += " Лиги: " + ", ".join(leagues) + "."
    return stats, note


# Sources are merged at the COMPETITION level; never add two sources for the
# same competition, and never present observed competitions as complete coverage.
METRIC_KEYS = ("matches", "goals", "assists", "minutes", "shots")


def _sum_metric(rows, getter):
    values = [getter(row) for row in rows]
    # Missing/null data should not silently turn into zero.
    if any(value is None or isinstance(value, bool) for value in values):
        return None
    return (
        sum(value for value in values if isinstance(value, (int, float)))
        if all(isinstance(value, (int, float)) for value in values)
        else None
    )


def _understat_competition_code(league):
    """Known aliases only; avoids accidental duplicate totals across providers."""
    name = normalized_name(league).replace(" ", "")
    codes = {
        "laliga": "spain-1",
        "primera division": "spain-1",
        "primeradivision": "spain-1",
        "epl": "england-1",
        "premierleague": "england-1",
        "bundesliga": "germany-1",
        "seriea": "italy-1",
        "ligue1": "france-1",
        "ligueone": "france-1",
        "rfpl": "russia-1",
        "russianpremierleague": "russia-1",
    }
    return codes.get(name, "understat:" + name)


def _api_competition_code(league):
    lid = league.get("id")
    known_ids = {
        140: "spain-1",
        39: "england-1",
        78: "germany-1",
        135: "italy-1",
        61: "france-1",
        235: "russia-1",
        2: "europe-ucl",
        3: "europe-uel",
        848: "europe-uecl",
        143: "spain-cup",
        45: "england-cup",
        253: "usa-mls",
    }
    if lid in known_ids:
        return known_ids[lid]
    # Do NOT dedupe by name alone when multiple tournaments have similar names.
    return "api:" + str(lid)


def _stats_from_api(items):
    fields = {
        "matches": lambda x: (x.get("games") or {}).get("appearences"),
        "goals": lambda x: (x.get("goals") or {}).get("total"),
        "assists": lambda x: (x.get("goals") or {}).get("assists"),
        "minutes": lambda x: (x.get("games") or {}).get("minutes"),
        "shots": lambda x: (x.get("shots") or {}).get("total"),
    }
    return {name: _sum_metric(items, getter) for name, getter in fields.items()} | {
        "passes": None
    }


def _stats_from_understat(items):
    fields = {
        "matches": "games",
        "goals": "goals",
        "assists": "assists",
        "minutes": "time",
        "shots": "shots",
    }
    return {
        name: _sum_metric(items, lambda row, field=col: safe_number(row.get(field)))
        for name, col in fields.items()
    } | {"passes": None}


def api_competition_records(api_rows):
    """Return one record per league ID even if player transferred mid-season."""
    grouped = {}
    for row in api_rows:
        for item in row.get("statistics") or []:
            league = item.get("league") or {}
            if league.get("id") is None:
                continue
            code = _api_competition_code(league)
            entry = grouped.setdefault(
                code,
                {
                    "name": league.get("name") or f"Турнир {league['id']}",
                    "provider": "API-Football",
                    "items": [],
                },
            )
            entry["items"].append(item)
    for code, entry in grouped.items():
        entry["key"] = code
        entry["stats"] = _stats_from_api(entry.pop("items"))
    return grouped


async def understat_competition_records(player_name, season):
    rows = await understat_rows()
    matches, identity_note = match_understat_player(rows, player_name)
    ids = {row.get("id") for row in matches if row.get("id")}
    if len(ids) != 1:
        return {}, "Understat: футболист не найден однозначно. " + identity_note
    pid = next(iter(ids))
    selected = [
        row
        for row in rows
        if row.get("id") == pid and safe_number(row.get("year")) == season
    ]
    grouped = {}
    for row in selected:
        league = (row.get("league") or "").strip()
        if not league:
            continue
        code = _understat_competition_code(league)
        entry = grouped.setdefault(
            code,
            {"name": league.replace("_", " "), "provider": "Understat", "items": []},
        )
        entry["items"].append(row)
    for code, entry in grouped.items():
        entry["key"] = code
        entry["stats"] = _stats_from_understat(entry.pop("items"))
    return grouped, identity_note


def combine_competitions(api_records, understat_records):
    """Prefer one provider for overlapping leagues, avoiding double counting.

    API-Football is prioritized for the current updateable feed. Understat
    supplies competitions not available from the API, primarily older leagues.
    """
    combined = dict(understat_records)
    combined.update(api_records)
    return sorted(
        combined.values(),
        key=lambda entry: (entry["name"].casefold(), entry["provider"]),
    )


# TheSportsDB free v1 API: playerstats rows are (season, league, team,
# statistic, value), not complete player summaries. Do NOT fabricate zeros
# or infer an absent tournament from the player's current club.
SPORTSDB_STATS_LIMIT = 10  # official free-tier maximum, not necessarily full season
_sportsdb_stats_cache = {}


def _sportsdb_season_ok(value, season):
    raw = (value or "").strip()
    # European leagues use 2024-2025; some leagues use calendar-year 2024.
    accepted = {
        str(season),
        f"{season}-{season + 1}",
        f"{season}/{season + 1}",
        f"{season}/{(season+1)%100:02d}",
        f"{season}-{(season+1)%100:02d}",
    }
    return raw in accepted


def _sportsdb_metric(name):
    # Only exact, confirmed meanings. Unknown metrics must not be guessed.
    aliases = {
        "appearances": "matches",
        "appearance": "matches",
        "apps": "matches",
        "matchesplayed": "matches",
        "matches": "matches",
        "gamesplayed": "matches",
        "goals": "goals",
        "goalsscored": "goals",
        "assists": "assists",
        "goalassists": "assists",
        "minutesplayed": "minutes",
        "minutes": "minutes",
        "minutesspent": "minutes",
        "shots": "shots",
        "totalshots": "shots",
        "shotstotal": "shots",
    }
    return aliases.get(normalized_name(name).replace(" ", ""))


def _sportsdb_league_code(name, league_id):
    normalized = normalized_name(name).replace(" ", "")
    # Map only unambiguous names. Known major leagues share our canonical key
    # with API-Football and Understat so the same tournament is counted once.
    known = {
        "spanishlaliga": "spain-1",
        "laliga": "spain-1",
        "englishpremierleague": "england-1",
        "premierleague": "england-1",
        "germanbundesliga": "germany-1",
        "bundesliga": "germany-1",
        "italianseriea": "italy-1",
        "seriea": "italy-1",
        "frenchligue1": "france-1",
        "ligue1": "france-1",
        "russianpremierleague": "russia-1",
        "uefachampionsleague": "europe-ucl",
        "championsleague": "europe-ucl",
        "uefaeuropaleague": "europe-uel",
        "europaleague": "europe-uel",
        "uefaeuropaconferenceleague": "europe-uecl",
        "uefaconferenceleague": "europe-uecl",
        "copa del rey": "spain-cup",
        "copadelrey": "spain-cup",
        "facup": "england-cup",
        "englishfacup": "england-cup",
        "mls": "usa-mls",
        "majorleaguesoccer": "usa-mls",
    }
    return known.get(normalized, "sportsdb:" + str(league_id or normalized))


def sportsdb_stats_records(rows, player_id, season):
    """Parse free API's per-statistic records with conservative null handling.

    Each row contains a *single* metric for a given league/team/season.
    A free response may be truncated to 10 rows. The function never treats
    missing metric rows as zero, and never rolls up 'total/all' rows.
    """
    valid = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        if str(row.get("idPlayer") or "") != str(player_id):
            continue
        if normalized_name(row.get("strSport")) not in {"soccer", "football"}:
            continue
        if not _sportsdb_season_ok(row.get("strSeason"), season):
            continue
        metric = _sportsdb_metric(row.get("strStatistic"))
        raw_amount = str(
            row.get("strValue") if row.get("strValue") is not None else ""
        ).strip()
        # Totals are counts, so reject decimals, percentages and descriptions.
        if not re.fullmatch(r"(?:\d+|\d{1,3}(?:,\d{3})+)", raw_amount):
            continue
        amount = int(raw_amount.replace(",", ""))
        if not metric:
            continue
        name = str(row.get("strLeague") or "").strip()
        if not name or normalized_name(name) in {
            "all",
            "total",
            "all competitions",
            "overall",
        }:
            continue
        valid.append((row, metric, int(amount), name))

    by_comp = {}
    for row, metric, amount, name in valid:
        code = _sportsdb_league_code(name, row.get("idLeague"))
        if code.startswith("sportsdb:") and not row.get("idLeague"):
            continue
        record = by_comp.setdefault(
            code, {"key": code, "name": name, "provider": "TheSportsDB", "metrics": {}}
        )
        team = str(
            row.get("idTeam") or normalized_name(row.get("strTeam")) or "unknown"
        )
        per_team = record["metrics"].setdefault(metric, {})
        # Duplicate values for the same team + metric can be an overall row,
        # a repeated data entry or a correction. Do not sum them twice.
        if team in per_team and per_team[team] != amount:
            per_team[team] = None
        else:
            per_team.setdefault(team, amount)

    for record in by_comp.values():
        result = {}
        for metric in METRIC_KEYS:
            by_team = record["metrics"].get(metric)
            if by_team and all(x is not None for x in by_team.values()):
                result[metric] = sum(by_team.values())
            else:
                result[metric] = None
        result["passes"] = None
        record["stats"] = result
        del record["metrics"]
    return by_comp


async def sportsdb_competition_records(player_name, season):
    """Optional third source. Strictly match identity before requesting stats.

    The free search may return only one player; no fuzzy guessing across people.
    """
    key = (normalized_name(player_name), season)
    cached = _sportsdb_stats_cache.get(key)
    if cached and time.monotonic() - cached[0] < 3600:
        return cached[1], cached[2]
    search = await public_json(f"{SPORTSDB_URL}/searchplayers.php", {"p": player_name})
    players = search.get("player") or [] if isinstance(search, dict) else []
    target = normalized_name(player_name)
    exact = [
        x
        for x in players
        if isinstance(x, dict)
        and (
            normalized_name(x.get("strPlayer")) == target
            or target
            in {
                normalized_name(a)
                for a in re.split(r"[,;/]", x.get("strPlayerAlternate") or "")
            }
        )
        and normalized_name(x.get("strSport") or "Soccer") in {"soccer", "football"}
    ]
    if len(exact) != 1 or not exact[0].get("idPlayer"):
        result = (
            {},
            "TheSportsDB: не удалось однозначно подтвердить футболиста по имени.",
        )
    else:
        pid = exact[0]["idPlayer"]
        payload = await public_json(
            f"{SPORTSDB_URL}/lookupplayerstats.php", {"id": pid}
        )
        rows = payload.get("playerstats") or [] if isinstance(payload, dict) else []
        parsed = sportsdb_stats_records(rows, pid, season)
        if len(rows) >= SPORTSDB_STATS_LIMIT:
            note = (
                "TheSportsDB: бесплатный API вернул максимум 10 статистических записей; "
                "сезоны, турниры и показатели могут отсутствовать в выдаче."
            )
        elif not rows:
            note = "TheSportsDB: статистические записи не получены."
        elif not parsed:
            note = "TheSportsDB: нет подходящих записей за выбранный сезон."
        else:
            note = "TheSportsDB: доступны отдельные показатели, полнота данных не подтверждена."
        result = parsed, note
    _sportsdb_stats_cache[key] = (time.monotonic(), *result)
    return result


def _comp_name_equivalent(a, b):
    # Dedupe known canonical names even if upstream IDs differ.
    def equivalence(label):
        key = normalized_name(label).replace(" ", "")
        return {
            "uefachampionsleague": "ucl",
            "championsleague": "ucl",
            "uefaeuropaleague": "uel",
            "europaleague": "uel",
            "spanishlaliga": "laliga",
            "laliga": "laliga",
            "englishpremierleague": "premierleague",
            "premierleague": "premierleague",
            "italianseriea": "seriea",
            "seriea": "seriea",
            "germanbundesliga": "bundesliga",
            "bundesliga": "bundesliga",
            "frenchligue1": "ligue1",
            "ligue1": "ligue1",
            "mls": "mls",
            "majorleaguesoccer": "mls",
            "copadelrey": "copadelrey",
            "spanishcopadelrey": "copadelrey",
            "facup": "facup",
            "englishfacup": "facup",
            "uefaeuropaconferenceleague": "uecl",
            "uefaconferenceleague": "uecl",
            "conferenceleague": "uecl",
        }.get(key, key)

    return bool(a and b) and equivalence(a) == equivalence(b)


# American Soccer Analysis: public, documented and CC BY-SA 4.0 licensed MLS API.
# The ASA data covers MLS seasons by calendar year and is not a source of cup,
# continental or international-team statistics.
_asa_cache = {"timestamp": 0.0, "players": None, "error": ""}
_asa_season_cache = {}
ASA_PAGE_SIZE = 1000


def asa_result_rows(payload):
    """Accept a JSON array (official ASA client shape) or structured wrappers."""
    if isinstance(payload, list):
        return [row for row in payload if isinstance(row, dict)]
    if isinstance(payload, dict):
        for key in ("data", "results", "players"):
            if isinstance(payload.get(key), list):
                return [row for row in payload[key] if isinstance(row, dict)]
    return []


def _asa_name_candidates(name):
    target = normalized_name(name)
    # API-Football abbreviates first names in profile search; aliases must be
    # explicit, never an unqualified surname/fuzzy match between people.
    known = {
        "l messi": "lionel messi",
        "leo messi": "lionel messi",
        "l suarez": "luis suarez",
    }
    return {target, known.get(target, target)}


def asa_player_match(players, player_name):
    targets = _asa_name_candidates(player_name)
    exact = [
        row
        for row in players
        if normalized_name(row.get("player_name")) in targets and row.get("player_id")
    ]
    ids = {str(row["player_id"]) for row in exact}
    return next(iter(ids)) if len(ids) == 1 else None


def asa_season_stats_rows(rows, pid):
    """Only direct counts; no guessed appearances or cross-provider metrics."""
    chosen = [r for r in rows if str(r.get("player_id")) == str(pid)]
    if len(chosen) != 1:
        return None
    row = chosen[0]

    def metric(k):
        raw = row.get(k)
        # Accept only whole, nonnegative observed counts; don't silently round xG.
        if isinstance(raw, bool) or raw is None:
            return None
        v = str(raw).strip()
        if not re.fullmatch(r"\d+(?:\.0+)?", v):
            return None
        return int(float(v))

    stats = {
        "matches": None,
        "goals": metric("goals"),
        "assists": metric("primary_assists"),
        "minutes": metric("minutes_played"),
        "shots": metric("shots"),
        "passes": None,
    }
    if not any(stats[k] is not None for k in ("goals", "assists", "minutes", "shots")):
        return None
    return stats


async def asa_mls_competition_records(player_name, season):
    """Fetch MLS stats by calendar year; never create 0 from a failed request.

    The ASA identity roster is paginated in groups of 1000 (per their official
    client), cached for 24 hours; failures are cached 15 minutes to keep the
    site usable when the provider is down.
    """
    if season < 2013:
        return {}, ""
    key = (normalized_name(player_name), season)
    cached = _asa_season_cache.get(key)
    if cached and time.monotonic() - cached[0] < 3600:
        return cached[1], cached[2]
    now = time.monotonic()
    if _asa_cache["players"] is None or now - _asa_cache["timestamp"] > 86400:
        if _asa_cache["error"] and now - _asa_cache["timestamp"] < 900:
            return {}, "ASA (MLS): временно недоступен."
        players = []
        try:
            async with httpx.AsyncClient(
                timeout=10,
                follow_redirects=True,
                headers={"User-Agent": "FootballStatsStudentProject/1.0"},
            ) as client:
                # Bound pagination, no massive unbounded crawl.
                for page in range(12):
                    response = await client.get(
                        f"{ASA_URL}/mls/players",
                        params={"offset": page * ASA_PAGE_SIZE},
                    )
                    response.raise_for_status()
                    batch = asa_result_rows(response.json())
                    players.extend(batch)
                    if len(batch) < ASA_PAGE_SIZE:
                        break
            if not players:
                raise ValueError("пустой ответ списка футболистов")
            _asa_cache.update(timestamp=now, players=players, error="")
        except (httpx.HTTPError, ValueError) as exc:
            _asa_cache.update(timestamp=now, players=None, error=str(exc)[:100])
            return {}, "ASA (MLS): данные сейчас недоступны."
    pid = asa_player_match(_asa_cache["players"], player_name)
    if not pid:
        return {}, ""
    try:
        async with httpx.AsyncClient(
            timeout=12,
            follow_redirects=True,
            headers={"User-Agent": "FootballStatsStudentProject/1.0"},
        ) as client:
            response = await client.get(
                f"{ASA_URL}/mls/players/xgoals",
                params={"player_id": pid, "season_name": str(season)},
            )
            response.raise_for_status()
            items = asa_result_rows(response.json())
        stats = asa_season_stats_rows(items, pid)
    except (httpx.HTTPError, ValueError):
        stats = None
    if not stats:
        result = (
            {},
            "ASA (MLS): за этот календарный год нет подтверждённых показателей.",
        )
    else:
        result = (
            {
                "usa-mls": {
                    "key": "usa-mls",
                    "name": "MLS (США, календарный год)",
                    "provider": "American Soccer Analysis",
                    "stats": stats,
                }
            },
            "ASA: MLS за календарный год; ассисты — только primary assists. "
            "Матчи не рассчитываются из количества ударов. Кубки и сборная не включены.",
        )
    _asa_season_cache[key] = (time.monotonic(), *result)
    return result


def combine_three_sources(api_records, understat_records, sportsdb_records):
    """One source per competition, precedence API > Understat > TheSportsDB.

    Avoid double counting even if IDs from different vendors differ but
    the competition name is demonstrably the same.
    """
    combined = {}
    for records in (sportsdb_records, understat_records, api_records):
        for code, entry in records.items():
            existing = next(
                (
                    key
                    for key, value in combined.items()
                    if key == code
                    or _comp_name_equivalent(value["name"], entry["name"])
                ),
                None,
            )
            if existing is not None:
                del combined[existing]
            combined[code] = entry
    return sorted(
        combined.values(), key=lambda e: (e["name"].casefold(), e["provider"])
    )


def is_national_team_competition(row):
    """Guard club totals from international competitions with known names.

    Unknown competitions are not automatically considered national; this is
    intentionally conservative, and a comprehensive competition-ID registry
    is still needed for production use.
    """
    code = row.get("key", "")
    label = normalized_name(row.get("name", ""))
    if "club world cup" in label or "intercontinental cup" in label:
        return False
    if code in {"api:1", "api:4", "api:5", "api:9"}:
        return True
    patterns = (
        "copa america",
        "world cup",
        "european championship",
        "uefa euro",
        "uefa nations league",
        "afcon",
        "africa cup of nations",
        "afc asian cup",
        "concacaf gold cup",
        "world cup qualification",
        "international friendlies",
        "international friendly",
    )
    return any(phrase in label for phrase in patterns)


def aggregate_competitions(records):
    """All AVAILABLE competitions, never a promise of a full-season career total."""
    result = {}
    for field in METRIC_KEYS:
        vals = [row["stats"].get(field) for row in records]
        result[field] = (
            sum(vals)
            if vals
            and all(
                isinstance(x, (int, float)) and not isinstance(x, bool) for x in vals
            )
            else None
        )
    result["passes"] = None  # accuracy percentages cannot be summed
    return result


async def assemble_season_data(player_name, season, api_rows, player_id=None):
    cached_rows = cached_player_rows(player_id, season) if player_id else []
    api_records = api_competition_records(cached_rows)
    for record in api_records.values():
        record["provider"] = "API-Football (локальный кеш турнира)"
    # Fresh per-player statistics take precedence over historical league cache.
    api_records.update(api_competition_records(api_rows))
    historical, identity_note = await understat_competition_records(player_name, season)
    sportsdb, sportsdb_note = await sportsdb_competition_records(player_name, season)
    asa, asa_note = await asa_mls_competition_records(player_name, season)
    competitions = combine_three_sources(api_records, historical, sportsdb)
    # MLS-specialist API takes priority over incomplete general-purpose feeds.
    if asa:
        competitions = [
            row
            for row in competitions
            if not any(
                row["key"] == key
                or _comp_name_equivalent(row["name"], candidate["name"])
                for key, candidate in asa.items()
            )
        ]
        competitions.extend(asa.values())
        competitions.sort(key=lambda e: (e["name"].casefold(), e["provider"]))
    # Additional *published match archive* for many players and tournaments.
    # Strict identity matching: do not merge players with similar surnames.
    # API/Understat remain authoritative for an overlapping competition.
    sb_records = sb.records_for_external_player(player_name, season)
    for extra in sb_records.values():
        if not any(
            _comp_name_equivalent(row["name"], extra["name"]) for row in competitions
        ):
            competitions.append(extra)
    competitions.sort(key=lambda e: (e["name"].casefold(), e["provider"]))
    providers = list(dict.fromkeys(row["provider"] for row in competitions))
    source_note = " ".join(
        part for part in (identity_note, sportsdb_note, asa_note) if part
    )
    return competitions, providers, source_note


async def enrich_season_stats(
    p, season, tournament="all", api_rows=None
):
    """Also used by comparison: show available-only aggregates with a warning."""
    competitions, providers, _ = await assemble_season_data(
        p["name"], season, api_rows or [], player_id=p.get("id")
    )
    selected = (
        [row for row in competitions if not is_national_team_competition(row)]
        if tournament == "all"
        else [row for row in competitions if row["key"] == tournament]
    )
    p["stats"] = aggregate_competitions(selected)
    p["sources"] = providers if selected else []
    if tournament == "all":
        p["extra_note"] = (
            "Сумма только по найденным соревнованиям. Полнота сезона НЕ подтверждена: "
            "если кубок или еврокубок отсутствует в источниках, он не включён."
        )
    else:
        p["extra_note"] = (
            "Показатели выбранного соревнования."
            if selected
            else "Нет данных по выбранному турниру."
        )
    return p


async def find_players(query):
    if not API_KEY:
        return []
    if len(query.strip()) < 3:
        return []
    # Profile search is independent of the season; statistics are loaded on the player page.
    rows = await api_get("players/profiles", {"search": query.strip()})
    return [from_api(r) for r in rows]


async def get_player(player_id, season):
    if not API_KEY:
        return None
    try:
        rows = await api_get("players", {"id": player_id, "season": season})
    except HTTPException:
        rows = []
    if rows:
        return from_api(rows[0])
    # The free tier may not include the selected season; still show the player profile.
    profiles = await api_get("players/profiles", {"player": player_id})
    return from_api(profiles[0]) if profiles else None




def understat_player_seasons(rows, player_id):
    return sorted(
        {
            safe_number(row.get("year"))
            for row in rows
            if row.get("id") == str(player_id)
            and safe_number(row.get("year")) is not None
        },
        reverse=True,
    )








@app.get("/historical/search", response_class=HTMLResponse)
async def historical_search(request: Request, q: str = ""):
    rows = await understat_rows()
    query = normalized_name(q)
    unique = {}
    if len(query) >= 2:
        for row in rows:
            pid = (row.get("id") or "").strip()
            name = row.get("player_name") or ""
            if pid.isdigit() and query in normalized_name(name):
                unique[pid] = name
    found = sorted(
        [{"id": pid, "name": name} for pid, name in unique.items()],
        key=lambda row: row["name"].casefold(),
    )
    return view(
        request,
        "historical_search.html",
        q=q,
        players=found[:80],
        total=len(found),
        error=_understat_cache["error"],
    )




@app.get("/historical/player/{player_id}", response_class=HTMLResponse)
async def historical_player(
    request: Request,
    player_id: int,
    season: int | None = Query(None, ge=2014, le=2030),
    tournament: str = "all",
):
    rows = await understat_rows()
    candidates = [r for r in rows if (r.get("id") or "") == str(player_id)]
    if not candidates:
        raise HTTPException(404, "Футболист не найден в историческом архиве")
    years = understat_player_seasons(rows, player_id)
    selected_year = season if season is not None else years[0]
    grouped = {}
    for row in candidates:
        if safe_number(row.get("year")) != selected_year:
            continue
        league = (row.get("league") or "").strip()
        if league:
            grouped.setdefault(league, []).append(row)
    records = [
        {
            "key": key,
            "name": key.replace("_", " "),
            "provider": "Understat (исторический CSV)",
            "stats": _stats_from_understat(items),
        }
        for key, items in sorted(grouped.items())
    ]
    selected = (
        records
        if tournament == "all"
        else [r for r in records if r["key"] == tournament]
    )
    stats = aggregate_competitions(selected)
    clubs = sorted(
        {
            (r.get("team_title") or "").strip()
            for r in candidates
            if safe_number(r.get("year")) == selected_year and r.get("team_title")
        }
    )
    return view(
        request,
        "historical_player.html",
        name=candidates[0].get("player_name"),
        player_id=player_id,
        years=years,
        season=selected_year,
        tournament=tournament,
        records=records,
        stats=stats,
        clubs=clubs,
    )














# Select the available historical database once at startup. Never change the
# data source in the middle of a visitor session after a background download.
_HISTORY_SOURCE = sd if sd.ready() else ha


def active_history():
    """Use the same historical dataset for every request until server restart."""
    return _HISTORY_SOURCE


def active_archive_status():
    primary = sd.status()
    fallback = ha.status()
    selected = active_history()
    result = dict(primary if selected is sd else fallback)
    result["primary"] = primary
    result["fallback"] = fallback
    result["source"] = (
        "salimt/football-datasets" if selected is sd else
        "dcaribou/transfermarkt-datasets" if ha.ready() else "not_ready"
    )
    return result


@app.on_event("startup")
async def _start_historical_archive():
    # Historic data is shipped with the server build. An automatic import would
    # silently swap source/season statistics while visitors use the website.
    # Preserve season_datalake.import_files for an explicit offline update.
    return






def _national_signature(data):
    """Stable fingerprint for an ESPN snapshot; never includes API credentials."""
    if not data:
        return ""
    # The snapshot's `fresh` flag changes with time, not with actual data.
    stable = {k: v for k, v in data.items() if k != "fresh"}
    return hashlib.sha256(json.dumps(stable, sort_keys=True, default=str).encode()).hexdigest()[:20]


@app.get("/api/player-refresh/{player_id}")
def player_refresh_state(player_id: int, season: int, watch_number: bool = False):
    """Cheap read-only check for data that finished downloading after render."""
    player = active_history().profile(player_id)
    if not player:
        raise HTTPException(404, "Футболист не найден")
    latest = pitch.snapshot(player_id, season)
    national_data = national.snapshot(player_id, season)
    number = ""
    if watch_number:
        params = {"name": pitch.norm(player.get("name", "")), "club": pitch.norm(player.get("club", ""))}
        cached = request_cache.read("footballstats-shirt", f"/players/{player_id}", params)
        number = str((cached or {}).get("number") or "") if isinstance(cached, dict) else ""
    return {
        "pitch": (latest or {}).get("checked_utc", ""),
        "national": _national_signature(national_data),
        "number": number,
    }


@app.get("/footballer/{player_id}", response_class=HTMLResponse)
async def footballer_profile(
    request: Request,
    player_id: int,
    season: int | None = None,
    tournament: str = "all",
    tab: str = "stats",
):
    history = active_history()
    p = history.profile(player_id)
    if not p:
        raise HTTPException(404, "Футболист не найден в исторической базе")
    archived_years = history.seasons(player_id)
    # European football seasons start in July: Jan–Jun 2027 is still 2026/27.
    this_year = pitch.current_season_start()
    years = sorted(set(archived_years + [this_year]), reverse=True)
    if season is None:
        # Show this season automatically if a live source is configured.
        # Otherwise continue to open the last available archived year.
        season = (
            this_year
            if pitch.key_available()
            else (archived_years[0] if archived_years else this_year)
        )
    if season is not None and season not in years:
        # Preserve an explicitly requested year. Missing data must not be
        # mislabelled as statistics from a different season.
        years = sorted(set(years + [season]), reverse=True)
    records = (
        history.season_competitions(player_id, season) if season is not None else []
    )
    rows = [
        {**r, "source": "Историческая база", "complete_fetch": None} for r in records
    ]
    live_status = None
    live_data = None
    national_status = None
    national_data = None
    if season is not None and season >= this_year and pitch.key_available():
        # A transfer may make an old club obsolete. In that case no live records
        # are shown; matching names without confirming identity is forbidden.
        # The archived dataset may stop at 2025 even when the live season is
        # 2027/28 or later. Use the last *available* archived competitions as
        # hints. Never treat those records as proof of the player's current club.
        recent = (
            history.season_competitions(player_id, archived_years[0])
            if archived_years
            else []
        )
        live_status = pitch.request_refresh(
            player_id, season, p["name"], p.get("club", ""), recent
        )
        live_data = pitch.snapshot(player_id, season)
        if live_data:
            for live in live_data.get("rows", []):
                if not live.get("matches"):
                    continue
                # Never add both historical and live totals for one competition.
                # Prefer a complete live snapshot; otherwise keep historical row.
                same = [
                    r
                    for r in rows
                    if pitch.norm(live["name"]) in pitch._league_aliases([r])
                ]
                if same:
                    if live.get("complete_fetch"):
                        rows = [r for r in rows if r not in same]
                    else:
                        continue
                rows.append(live)
    # ESPN national-team stats are separate from PitchAPI club statistics.
    # The World Cup played June/July 2026 belongs to 2025/26, even though its
    # July matches occur after the usual football-season boundary. Allow ESPN
    # for that specific archived tournament without replacing any archive files.
    use_national = (
        tab == "stats"
        and season is not None
        and (season >= this_year or national.has_summer_world_cup(season))
    )
    if use_national:
        national_status = national.request_refresh(player_id, season, p["name"], p.get("country", ""))
        national_data = national.snapshot(player_id, season)
        if national_data:
            for national_row in national_data.get("rows", []):
                if not national_row.get("matches"):
                    continue
                # Prefer verified ESPN match records over an archive's older
                # World Cup aggregate for the *same* displayed tournament.
                # No source files or unrelated historical tournaments change.
                if national_row["code"] == "espn:fifa.world":
                    rows = [
                        r
                        for r in rows
                        if not (
                            r.get("national")
                            and (
                                r.get("code") == "espn:fifa.world"
                                or pitch.norm(r.get("name"))
                                in ("world cup", "fifa world cup")
                                or pitch.norm(r.get("code"))
                                in ("world cup", "fifa world cup")
                                or str(r.get("name") or "").strip().lower()
                                == "чемпионат мира"
                            )
                        )
                    ]
                else:
                    rows = [r for r in rows if r.get("code") != national_row["code"]]
                rows.append(national_row)
    allowed = {r["code"] for r in rows}
    if tournament != "all" and tournament not in allowed:
        tournament = "all"
    selected = (
        [r for r in rows if not r["national"] or r.get("source") == "ESPN"]
        if tournament == "all"
        else [r for r in rows if r["code"] == tournament]
    )
    label = (
        "Football Datasets (исторический архив)"
        if history is sd
        else "transfermarkt-datasets (исторический архив)"
    )
    # Wikipedia honours are separate from match statistics and the old
    # TheSportsDB trophies feed (which mixes personal awards with cups).
    honours = (
        await wiki.get_honours(
            p["name"],
            birth=p.get("birth") or p.get("date_of_birth") or p.get("dateOfBirth"),
            country=p.get("country"),
        )
        if tab == "achievements"
        else {"team": [], "individual": [], "source": "", "note": ""}
    )
    trophies = honours["team"]
    personal_awards = honours["individual"]
    trophy_note = honours["note"]
    age = None
    birth = p.get("birth") or p.get("date_of_birth") or p.get("dateOfBirth")

    if birth:
        try:
            from datetime import date

            born = date.fromisoformat(str(birth)[:10])
            today = date.today()
            age = (
                today.year
                - born.year
                - ((today.month, today.day) < (born.month, born.day))
            )
        except (ValueError, TypeError):
            pass
    # Shirt number is optional current-club metadata. Fetch separately from
    # season statistics, only on Overview. Keep the archive's own value if any.
    watch_number = False
    if tab == "overview" and not p.get("number"):
        latest_rows = (
            history.season_competitions(player_id, max(archived_years))
            if archived_years
            else []
        )
        shirt = pitch.cached_shirt_number(
            player_id, p.get("name", ""), p.get("club", ""), latest_rows
        )
        if shirt is not None:
            p = {**p, "number": shirt}
        elif pitch.key_available() and p.get("club") and latest_rows:
            watch_number = True
    # Goalkeeper-only statistics are sourced from verified match-level PitchAPI
    # rows. Historical and national-team rows without these metrics stay unknown.
    position = str(p.get("position") or "").casefold().strip()
    is_goalkeeper = (position in {"gk", "g", "goalkeeper", "keeper", "torwart", "вратарь",
                                  "portero", "gardien", "goleiro"}
                     or "goalkeeper" in position or "вратар" in position)
    goalkeeper_stats = {"saves": None, "clean_sheets": None}
    if is_goalkeeper and selected:
        for metric in goalkeeper_stats:
            if all(row.get("source") == "PitchAPI" and row.get("complete_fetch")
                   and row.get(metric) is not None for row in selected):
                goalkeeper_stats[metric] = sum(row[metric] for row in selected)
    totals = history.totals(selected)
    # When we have no records yet, do not present "0 matches, 0 goals" as
    # verified season totals; show unknown (dash) in the existing template.
    if not selected:
        totals = {field: None for field in totals}
    # Poll only while optional data is being fetched in the background.
    # The observer never calls an external provider or writes historical records.
    refresh_watch = None
    if live_status in {"updating", "queued"} or national_status in {"updating", "queued"} or watch_number:
        refresh_watch = {
            "season": season,
            "pitch": (live_data or {}).get("checked_utc", ""),
            "national": _national_signature(national_data),
            "number": str(p.get("number") or ""),
            "watch_pitch": live_status in {"updating", "queued"},
            "watch_national": national_status in {"updating", "queued"},
            "watch_number": watch_number,
        }
    return view(
        request,
        "footballer.html",
        refresh_watch=refresh_watch,
        player=p,
        years=years,
        season=season,
        competitions=rows,
        tournament=tournament,
        stats=totals,
        is_goalkeeper=is_goalkeeper,
        goalkeeper_stats=goalkeeper_stats,
        career=history.career(player_id) if tab == "career" else [],
        tab=tab,
        trophies=trophies,
        personal_awards=personal_awards,
        honours_source=honours["source"],
        trophy_note=trophy_note,
        history_source=label,
        history_source_url=(
            sd.REPOSITORY
            if history is sd
            else "https://github.com/dcaribou/transfermarkt-datasets"
        ),
        pitch_enabled=pitch.key_available(),
        live_status=live_status,
        live_data=live_data,
        this_year=this_year,
        age=age,
    )


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return view(request, "home.html", players=[])


@app.get("/search", response_class=HTMLResponse)
async def search(
    request: Request,
    q: str = "",
    season: int | None = Query(None, ge=2010, le=2030),
    external: bool = False,
):
    if season is None:
        season = pitch.current_season_start()
    # Prioritize the large historical database. Never block archival search on
    # an API key's free-tier availability or a slow Understat CSV request.
    archive_players = active_history().search_players(q) if q.strip() else []
    error = ""
    players = []
    historical_results = []
    if (
        q.strip()
        and (not archive_players or external)
        and active_archive_status()["status"] not in {"downloading", "importing"}
    ):
        try:
            players = await find_players(q) if API_KEY else []
        except HTTPException:
            error = "Поиск API-Football временно недоступен."
        # Understat search is a fallback only; the historical database takes priority.
        if len(normalized_name(q)) >= 2 and (not players or external):
            historic = await understat_rows()
            found = {}
            term = normalized_name(q)
            for row in historic:
                name = row.get("player_name") or ""
                pid = (row.get("id") or "").strip()
                if pid.isdigit() and term in normalized_name(name):
                    found[pid] = name
            historical_results = [
                dict(id=pid, name=name)
                for pid, name in sorted(
                    found.items(), key=lambda item: item[1].casefold()
                )[:40]
            ]
    return view(
        request,
        "search.html",
        players=players,
        historical_results=historical_results,
        archive_players=archive_players,
        archive_state=active_archive_status(),
        error=error,
        q=q,
        season=season,
        external=external,
    )




@app.get("/player/{player_id}", response_class=HTMLResponse)
async def player(
    request: Request,
    player_id: int,
    tab: str = "overview",
    season: int | None = Query(None, ge=2010, le=2030),
    tournament: str = "all",
):
    if season is None:
        season = pitch.current_season_start()
    p = await get_player(player_id, season)
    if not p:
        raise HTTPException(404, "Футболист не найден")
    if tab not in {"overview", "career", "stats", "achievements"}:
        tab = "overview"
    p["sources"] = (
        ["API-Football (профиль и доступная статистика)"]
        if API_KEY
        else ["Демонстрационные данные"]
    )
    p["extra_note"] = ""
    if API_KEY:
        club_source = await refresh_current_club(p)
        if club_source:
            p["sources"].append(club_source)
    if API_KEY and tab == "career":
        extra = await extra_career(p["name"])
        p["career"] = extra["career"]
        if p["club"] and p["club"] != "—":
            current_norm = normalized_name(p["club"])
            if not any(current_norm in normalized_name(c) for c in p["career"]):
                p["career"].append(p["club"] + " (текущий клуб по профилю API)")
        p["sources"].extend(extra["sources"])
        p["extra_note"] = extra["extra_note"]
    if API_KEY:
        try:
            trophies = (
                await api_get("trophies", {"player": player_id})
                if tab == "achievements"
                else []
            )
            p["team_trophies"] = _team_honours(trophies, provider="API-Football")
            p["achievements"] = []  # Show team trophies only, not personal awards.
            p["trophy_source"] = "API-Football"
            if tab == "career" and not p["career"]:
                transfers = await api_get("transfers", {"player": player_id})
                clubs = []
                for block in transfers:
                    for t in block.get("transfers", []):
                        club = (t.get("teams") or {}).get("in") or {}
                        name = club.get("name")
                        if name and name not in clubs:
                            clubs.append(name)
                p["career"] = clubs
                if clubs:
                    p["sources"].append("API-Football (переходы, не полная карьера)")
        except HTTPException:
            pass  # Show available player information even if auxiliary API endpoint fails.
    if tab == "achievements" and not p.get("team_trophies"):
        p["team_trophies"], p["trophy_note"] = await sportsdb_team_trophies(p["name"])
        if p["team_trophies"]:
            p["trophy_source"] = "TheSportsDB"
    leagues = []
    competition_rows = []
    stat_as_of = None
    if tab == "stats":
        api_rows = []
        if API_KEY:
            try:
                api_rows = await api_get("players", {"id": player_id, "season": season})
            except HTTPException as exc:
                p["api_error"] = str(exc.detail)
        competition_rows, providers, identity_note = await assemble_season_data(
            p["name"], season, api_rows, player_id=player_id
        )
        leagues = [
            (
                row["key"],
                row["name"]
                + (" (сборная)" if is_national_team_competition(row) else "")
                + " — "
                + row["provider"],
            )
            for row in competition_rows
        ]
        available_keys = {key for key, label in leagues}
        if tournament != "all" and tournament not in available_keys:
            tournament = "all"
            p["selection_note"] = "Выбранный турнир отсутствует в доступных данных."
        selected = (
            [row for row in competition_rows if not is_national_team_competition(row)]
            if tournament == "all"
            else [row for row in competition_rows if row["key"] == tournament]
        )
        p["stats"] = aggregate_competitions(selected)
        p["sources"] = list(dict.fromkeys(row["provider"] for row in selected))
        p["coverage_note"] = (
            "Показана сумма только по доступным клубным соревнованиям. Матчи сборных исключены. "
            "Полный охват сезона не подтверждён — отсутствующие кубки и еврокубки не учитываются."
            if tournament == "all"
            else "Показатели только выбранного турнира. Сборная считается отдельно, если есть данные."
        )
        p["extra_note"] = ((identity_note + " ") if identity_note else "") + (
            "Не нашлось статистики за выбранный сезон." if not selected else ""
        )
        # Retrieval timestamp (not a claim about the provider's last actual update).
        stat_as_of = datetime.now(timezone.utc).strftime("%d.%m.%Y %H:%M UTC")
    return view(
        request,
        "player.html",
        player=p,
        tab=tab,
        season=season,
        tournament=tournament,
        leagues=leagues,
        competition_rows=competition_rows,
        stat_as_of=stat_as_of,
    )


def comparison_rows(first_stats, second_stats, metrics):
    """Presentation only: do not change source values or calculated statistics.

    Green highlights a strictly better known result. Lower cards are better.
    Missing, nonnumeric, and equal values never receive a winner highlight.
    """

    def comparable(value):
        if isinstance(value, bool) or value is None:
            return None
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str) and re.fullmatch(
            r"\s*[0-9]+(?:[.,][0-9]+)?\s*%?\s*", value
        ):
            return float(value.strip().rstrip("%").strip().replace(",", "."))
        return None

    rows = []
    for key, label in metrics:
        left = (first_stats or {}).get(key)
        right = (second_stats or {}).get(key)
        lnum, rnum = comparable(left), comparable(right)
        better = None
        if lnum is not None and rnum is not None and lnum != rnum:
            lower_is_better = key in {"yellow", "red"}
            better = (
                "first"
                if ((lnum < rnum) if lower_is_better else (lnum > rnum))
                else "second"
            )
        rows.append(
            {
                "key": key,
                "label": label,
                "first": left,
                "second": right,
                "winner": better,
            }
        )
    return rows




def comparison_season_rows(history, player_id, season, player):
    """Use the same recorded season sources as the player's Stats tab.

    Historical results remain untouched. A currently active season can include
    a verified PitchAPI snapshot and ESPN national-team match records. Each
    live request is started through the existing quota-conscious background
    cache; we never wait for the network or fabricate missing statistics.
    """
    rows = list(history.season_competitions(player_id, season))
    current = pitch.current_season_start()
    if season >= current and pitch.key_available():
        years = history.seasons(player_id)
        recent = (
            history.season_competitions(player_id, years[0]) if years else []
        )
        pitch.request_refresh(
            player_id, season, player["name"], player.get("club", ""), recent
        )
        live_data = pitch.snapshot(player_id, season)
        if live_data:
            for live in live_data.get("rows", []):
                if not live.get("matches"):
                    continue
                same = [
                    row for row in rows
                    if pitch.norm(live["name"]) in pitch._league_aliases([row])
                ]
                if same:
                    if live.get("complete_fetch"):
                        rows = [row for row in rows if row not in same]
                    else:
                        continue
                rows.append(live)

    if season >= current or national.has_summer_world_cup(season):
        national.request_refresh(
            player_id, season, player["name"], player.get("country", "")
        )
        national_data = national.snapshot(player_id, season)
        if national_data:
            for national_row in national_data.get("rows", []):
                if not national_row.get("matches"):
                    continue
                if national_row["code"] == "espn:fifa.world":
                    rows = [
                        row for row in rows
                        if not (
                            row.get("national")
                            and (
                                row.get("code") == "espn:fifa.world"
                                or pitch.norm(row.get("name"))
                                in ("world cup", "fifa world cup")
                                or pitch.norm(row.get("code"))
                                in ("world cup", "fifa world cup")
                                or str(row.get("name") or "").strip().lower()
                                == "чемпионат мира"
                            )
                        )
                    ]
                else:
                    rows = [
                        row for row in rows
                        if row.get("code") != national_row["code"]
                    ]
                rows.append(national_row)
    return rows

@app.get("/compare/history", response_class=HTMLResponse)
async def compare_history(
    request: Request,
    first: int | None = None,
    second: int | None = None,
    season: int | None = Query(None, ge=1950, le=2030),
    tournament: str = "all",
):
    """Compare two players in the chosen season, including cached live matches."""
    if season is None:
        season = pitch.current_season_start()
    history = active_history()
    a = history.profile(first) if first else None
    b = history.profile(second) if second else None
    rows_a = comparison_season_rows(history, first, season, a) if a else []
    rows_b = comparison_season_rows(history, second, season, b) if b else []
    shared_codes = {r["code"] for r in rows_a} & {r["code"] for r in rows_b}
    common = sorted(
        [
            (code, next(r["name"] for r in rows_a if r["code"] == code))
            for code in shared_codes
        ],
        key=lambda item: item[1].casefold(),
    )
    if tournament not in shared_codes:
        tournament = "all"

    def calculate(rows):
        if tournament == "all":
            # Match the profile's season-total rule: include club games and
            # verified ESPN national appearances, not unrelated archival
            # national-team aggregates that may belong to a calendar year.
            relevant = [
                r for r in rows
                if not r["national"] or r.get("source") == "ESPN"
            ]
        else:
            relevant = [r for r in rows if r["code"] == tournament]
        if not relevant:
            return {key: None for key in (
                "matches", "goals", "assists", "minutes", "yellow", "red"
            )}
        return history.totals(relevant)

    stats_a = calculate(rows_a)
    stats_b = calculate(rows_b)
    return view(
        request,
        "compare.html",
        comparison_source="history",
        first=a,
        second=b,
        first_id=first,
        second_id=second,
        season=season,
        tournament=tournament,
        competitions=common,
        first_stats=stats_a,
        second_stats=stats_b,
        comparison_rows=comparison_rows(
            stats_a,
            stats_b,
            [
                ("matches", "Матчи"),
                ("goals", "Голы"),
                ("assists", "Ассисты"),
                ("minutes", "Минуты"),
                ("yellow", "Жёлтые карточки"),
                ("red", "Красные карточки"),
            ],
        ),
        archive_state=active_archive_status(),
        source_name=(
            "Football Datasets" if history is sd else "transfermarkt-datasets"
        ),
    )


def comparison_side(side):
    """Normalize comparison picker side without altering either data source."""
    return side if side in ("first", "second") else "first"


@app.get("/compare/history/find", response_class=HTMLResponse)
async def compare_history_find(
    request: Request,
    q: str = "",
    side: str = "first",
    season: int | None = Query(None, ge=1950, le=2030),
    tournament: str = "all",
    first: int | None = None,
    second: int | None = None,
):
    if season is None:
        season = pitch.current_season_start()
    side = comparison_side(side)
    players = active_history().search_players(q) if len(q.strip()) >= 2 else []
    return view(
        request,
        "compare_find.html",
        comparison_source="history",
        players=players,
        q=q,
        side=side,
        season=season,
        tournament=tournament,
        first_id=first,
        second_id=second,
        archive_state=active_archive_status(),
    )


@app.get("/compare", response_class=HTMLResponse)
async def compare(
    request: Request,
    first: int | None = None,
    second: int | None = None,
    season: int | None = Query(None, ge=2010, le=2030),
):
    if season is None:
        season = pitch.current_season_start()
    if not API_KEY:
        params = {"season": season}
        if first is not None:
            params["first"] = first
        if second is not None:
            params["second"] = second
        return RedirectResponse(
            f"/compare/history?{urlencode(params)}", status_code=303
        )
    p1 = await get_player(first, season) if first else None
    p2 = await get_player(second, season) if second else None
    if p1:
        p1 = await enrich_season_stats(p1, season)
    if p2:
        p2 = await enrich_season_stats(p2, season)
    return view(
        request,
        "compare.html",
        comparison_source="api",
        first=p1,
        second=p2,
        comparison_rows=comparison_rows(
            p1.get("stats") if p1 else {},
            p2.get("stats") if p2 else {},
            [
                ("matches", "Матчи"),
                ("goals", "Голы"),
                ("assists", "Голевые передачи"),
                ("minutes", "Минуты"),
                ("shots", "Удары"),
                ("passes", "Точность передач"),
            ],
        ),
        season=season,
        first_id=first,
        second_id=second,
    )


@app.get("/compare/find", response_class=HTMLResponse)
async def compare_find(
    request: Request,
    q: str = "",
    side: str = "first",
    season: int | None = Query(None, ge=2010, le=2030),
    first: int | None = None,
    second: int | None = None,
):
    if season is None:
        season = pitch.current_season_start()
    side = comparison_side(side)
    if not API_KEY:
        params = {"q": q, "side": side, "season": season}
        if first is not None:
            params["first"] = first
        if second is not None:
            params["second"] = second
        return RedirectResponse(
            "/compare/history/find?" + urlencode(params), status_code=303
        )
    players = await find_players(q) if len(q.strip()) >= 3 else []
    return view(
        request,
        "compare_find.html",
        comparison_source="api",
        players=players,
        q=q,
        side=side,
        season=season,
        first_id=first,
        second_id=second,
    )


@app.get("/health")
async def health():
    return {"status": "ok", "mode": mode()}




