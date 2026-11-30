"""FootballStats honours: live team trophies + live individual awards.

Team trophies: API-Football. Individual awards: live TheSportsDB player honours endpoint.
No hardcoded winners, personal award rows, player identifiers or offline fallbacks.
Existing main.py, statistics and comparison pages do not need replacing.
"""
from __future__ import annotations

import os
import re
import sqlite3
import unicodedata
from pathlib import Path

import httpx
from dotenv import load_dotenv

import request_cache

ROOT = Path(__file__).resolve().parent
API = "https://v3.football.api-sports.io"
PROVIDER = "footballstats-trophies-api-only-v1"  # Keep already cached successful records.
SOURCE = "https://api-sports.io/documentation/football/v3"
SEARCH_TTL = 14 * 24 * 60 * 60
TROPHY_TTL = 24 * 60 * 60
MAX_SEARCH_CALLS = 3  # Protect the free-tier daily quota.


class _APIError(Exception):
    pass


def _norm(value):
    value = unicodedata.normalize("NFKD", str(value or ""))
    value = "".join(c for c in value if not unicodedata.combining(c))
    return " ".join(re.findall(r"[^\W_]+", value.casefold()))


def _tokens(value):
    return _norm(value).split()


def _canonical_name(value):
    words = _tokens(value)
    while words and words[-1] in {"jr", "junior", "ii", "iii"}:
        words.pop()
    return words


def _birth_date(value):
    found = re.search(r"(?:19|20)\d\d-\d\d-\d\d", str(value or ""))
    return found.group() if found else ""


def _archive_identity(name):
    """Find identity metadata only; trophies still come exclusively from API.

    This avoids editing main.py and does not make up any achievement records.
    If duplicate names exist in the historical archive, do not guess.
    """
    for db in (ROOT / "data" / "salimt" / "seasons.sqlite3",
               ROOT / "data" / "transfermarkt" / "historical.sqlite3"):
        if not db.is_file():
            continue
        try:
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2) as con:
                rows = con.execute(
                    "SELECT birth, country FROM players WHERE name=? LIMIT 3", (name,)
                ).fetchall()
            if len(rows) == 1:
                return _birth_date(rows[0][0]), _norm(rows[0][1])
            if len(rows) > 1:
                return "", ""
        except (sqlite3.Error, OSError):
            pass
    return "", ""


def _name_match(requested, profile):
    """Compare actual name components, not last tokens of compound surnames.

    E.g. Lionel Messi matches provider's L. Messi / Lionel Andrés / Messi
    Cuccittini; Kylian Mbappé matches a compound surname Mbappé Lottin.
    """
    req = _canonical_name(requested)
    if not req:
        return False
    shown = _canonical_name(profile.get("name"))
    first = _canonical_name(profile.get("firstname"))
    last = _canonical_name(profile.get("lastname"))
    # Exact displayed name (also works for one-name players such as Neymar).
    if req == shown:
        return True
    if len(req) == 1:
        return len(shown) == 1 and req == shown
    # Exact first and last tokens in the display name.
    if len(shown) >= 2 and req[0] == shown[0] and req[-1] == shown[-1]:
        return True
    # Many API-Football profiles abbreviate the first name in "name" but
    # provide full first and last names in separate fields.
    if first and last and req[0] == first[0] and (req[-1] in last):
        return True
    # If provider only exposes "L. Messi", initials need corroboration from
    # the archive's date of birth (checked by the caller).
    return False


def _profile_matches(requested, profile, *, birth=""):
    if not isinstance(profile, dict):
        return False
    api_birth = _birth_date((profile.get("birth") or {}).get("date") if isinstance(profile.get("birth"), dict) else profile.get("birth"))
    if birth and api_birth != birth:
        return False  # Different/unknown identity; avoid misattributed trophies.
    if _name_match(requested, profile):
        return True
    req = _canonical_name(requested)
    shown = _canonical_name(profile.get("name"))
    # Abbreviated first name may be used only with a matching birthdate.
    return bool(birth and api_birth == birth and len(req) >= 2 and len(shown) >= 2
                and req[-1] == shown[-1] and shown[0] == req[0][:1])


def _search_terms(name):
    words = _canonical_name(name)
    terms = []
    for word in reversed(words):
        if len(word) >= 4 and word not in terms:
            terms.append(word)
    return terms[:2]


async def _api(path, params, key):
    cache = request_cache.read(PROVIDER, path, params)
    if cache is not None:
        return cache
    try:
        async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
            response = await client.get(API + "/" + path, params=params,
                                        headers={"x-apisports-key": key})
        response.raise_for_status()
        payload = response.json()
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code in (401, 403):
            raise _APIError("API-Football отклонил доступ: проверь ключ и тариф.") from exc
        raise _APIError("API-Football временно недоступен.") from exc
    except (httpx.HTTPError, ValueError) as exc:
        raise _APIError("Не удалось связаться с API-Football.") from exc
    if not isinstance(payload, dict):
        raise _APIError("API-Football прислал неожиданный ответ.")
    errors = payload.get("errors")
    if errors:
        problem = str(errors).lower()
        if any(w in problem for w in ("limit", "quota", "exceeded", "too many")):
            raise _APIError("Превышен лимит запросов API-Football. Попробуйте позже.")
        raise _APIError("API-Football отклонил запрос. Проверь тариф и доступ.")
    if not isinstance(payload.get("response"), list):
        raise _APIError("API-Football прислал неожиданный ответ.")
    request_cache.write(PROVIDER, path, params, payload,
                        SEARCH_TTL if path == "players/profiles" else TROPHY_TTL)
    return payload


async def _player_id(player_name, key, *, birth="", country=""):
    """Use API player IDs only after corroborating identity.

    Stop after a small number of searches to respect free API quotas. Incomplete
    paginated searches may only return a player with a confirmed birth date.
    """
    terms = _search_terms(player_name)
    if not terms:
        return None
    search_calls = 0
    candidates = {}
    complete = True
    for term in terms:
        page = 1
        while search_calls < MAX_SEARCH_CALLS:
            params = {"search": term}
            if page > 1:
                params["page"] = page
            payload = await _api("players/profiles", params, key)
            search_calls += 1
            for row in payload["response"]:
                if not isinstance(row, dict):
                    continue
                profile = row.get("player") or row
                if not _profile_matches(player_name, profile, birth=birth):
                    continue
                try:
                    pid = int(profile.get("id"))
                    if pid > 0:
                        candidates[pid] = profile
                except (ValueError, TypeError):
                    pass
            # A matching historical birth date is stronger than a name alone.
            # It allows an early return even for heavily paginated surnames.
            if birth:
                verified = {
                    pid for pid, profile in candidates.items()
                    if _birth_date((profile.get("birth") or {}).get("date")
                                   if isinstance(profile.get("birth"), dict)
                                   else profile.get("birth")) == birth
                }
                if len(verified) == 1:
                    return next(iter(verified))
                if len(verified) > 1:
                    return None
            paging = payload.get("paging")
            try:
                total = int(paging.get("total", 1)) if isinstance(paging, dict) else 1
            except (ValueError, TypeError):
                total = 1
            if page >= total:
                break
            if search_calls >= MAX_SEARCH_CALLS:
                complete = False
                break
            page += 1
        if candidates and not birth:
            break
        if search_calls >= MAX_SEARCH_CALLS:
            complete = False
            break
    if not complete:
        return None
    if birth:
        # Verified birthdays already returned above. If none matched, abstain.
        return None
    if len(candidates) == 1:
        return next(iter(candidates))
    if len(candidates) > 1 and country:
        same_country = [
            pid for pid, profile in candidates.items()
            if _norm(profile.get("nationality")) == country
        ]
        if len(same_country) == 1:
            return same_country[0]
    return None


def _sort_year(season):
    match = re.search(r"(?:19|20)\d{2}", str(season))
    return int(match.group()) if match else 9999


def _parse_team_wins(rows):
    wins, seen = [], set()
    for row in rows:
        if not isinstance(row, dict) or str(row.get("place") or "").strip().casefold() != "winner":
            continue
        title = str(row.get("league") or "").strip()
        season = str(row.get("season") or "").strip()
        if not title or not season:
            continue
        unique = (_norm(title), season)
        if unique in seen:
            continue
        seen.add(unique)
        wins.append({"name": title, "year": season, "team": ""})
    return sorted(wins, key=lambda item: (_sort_year(item["year"]), item["year"], item["name"].casefold()))


# Individual awards: TheSportsDB live "Lookup Player Honours" endpoint.
# No manually entered players, winning years, or trophies. This provider's
# free API may return only the first few awards, so the display is not a
# comprehensive biography.
SPORTSDB_API = "https://www.thesportsdb.com/api/v1/json/123"
SPORTSDB_PROVIDER = "footballstats-personal-tsdb-live-v1"
SPORTSDB_SEARCH_TTL = 7 * 24 * 60 * 60
SPORTSDB_HONOURS_TTL = 24 * 60 * 60


class _PersonalError(Exception):
    pass


class _Awards(list):
    """Individual award rows with metadata used by existing templates."""

    def __init__(self, items=(), *, source="", note=""):
        super().__init__(items)
        self.source = source
        self.note = note


async def _sportsdb(path, params, ttl):
    """Only actual validated responses are cached; never invent backup data."""
    cached = request_cache.read(SPORTSDB_PROVIDER, path, params)
    if cached is not None:
        return cached
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(12.0, connect=5.0), follow_redirects=True,
            headers={"User-Agent": "FootballStats-StudentProject/1.0", "Accept": "application/json"},
        ) as client:
            response = await client.get(f"{SPORTSDB_API}/{path}", params=params)
        if response.status_code == 429:
            raise _PersonalError("TheSportsDB ограничил количество запросов (HTTP 429). Попробуйте позже.")
        response.raise_for_status()
        data = response.json()
    except _PersonalError:
        raise
    except httpx.TimeoutException as exc:
        raise _PersonalError("TheSportsDB не ответил вовремя. Попробуйте позже.") from exc
    except (httpx.HTTPError, ValueError) as exc:
        raise _PersonalError("Не удалось загрузить личные награды из TheSportsDB.") from exc
    if not isinstance(data, dict):
        raise _PersonalError("TheSportsDB вернул некорректные данные.")
    request_cache.write(SPORTSDB_PROVIDER, path, params, data, ttl)
    return data


def _sportsdb_identity(name, birth, player_rows):
    """Match a real player by name and, when supplied, full date of birth."""
    requested = _canonical_name(name)
    birth = _birth_date(birth)
    if not requested or not isinstance(player_rows, list):
        return None
    found = {}
    for row in player_rows:
        if not isinstance(row, dict):
            continue
        sport = _norm(row.get("strSport"))
        if sport and sport not in {"soccer", "football"}:
            continue
        labels = [row.get("strPlayer", ""), row.get("strPlayerAlternate", "")]
        verified_name = False
        for raw in labels:
            words = _canonical_name(raw)
            if not words:
                continue
            if requested == words:
                verified_name = True
                break
            # "Lamine Yamal" vs "Lamine Yamal Nasraoui Ebana".
            if len(requested) >= 2 and len(words) >= 2 and requested == words[:len(requested)]:
                verified_name = True
                break
        if not verified_name:
            continue
        date = _birth_date(row.get("dateBorn"))
        if birth and date != birth:
            continue
        try:
            player_id = int(row.get("idPlayer", ""))
            if player_id > 0:
                found[player_id] = row
        except (ValueError, TypeError):
            continue
    return next(iter(found)) if len(found) == 1 else None


def _is_individual_honour(name):
    """Classify award *types*, not players or pre-entered winners."""
    norm = _norm(name)
    # Ignore second-place finishes and non-award announcements.
    excluded = (
        "runner up", "runnerup", "finalist", "nominee", "nominated",
        "shortlist", "third place", "second place", "semi finalist",
    )
    if any(term in norm for term in excluded):
        return False
    keywords = (
        "ballon d or", "golden ball", "golden boy", "golden boot",
        "golden shoe", "golden glove", "golden foot", "kopa trophy",
        "yashin trophy", "pichichi", "gerd muller trophy", "socrates award",
        "best player", "best young", "best goalkeeper", "best forward",
        "player of the", "player of season", "player of year",
        "young player", "most valuable player", "mvp", "top scorer",
        "top goalscorer", "top goal scorer", "footballer of the",
        "fifa the best", "uefa mens player", "uefa women", "puskas",
        "silver boot", "bronze boot", "world xi", "team of the season",
        "team of the year", "fifpro", "iffhs", "rookie of the year",
        "young talent", "breakthrough player", "best eleven", "best xi",
    )
    return any(term in norm for term in keywords)


def _parse_sportsdb_individual(rows):
    awards, seen = [], set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        if str(row.get("strSport") or "Soccer").casefold() not in {"soccer", "football"}:
            continue
        name = str(row.get("strHonour") or "").strip()
        season = str(row.get("strSeason") or "").strip()
        if not name or not _is_individual_honour(name):
            continue
        identity = (_norm(name), season)
        if identity in seen:
            continue
        seen.add(identity)
        awards.append({"name": name, "year": season})
    return sorted(awards, key=lambda a: (_sort_year(a["year"]), a["year"], a["name"].casefold()))


async def _get_personal_awards(player_name, birth):
    search = await _sportsdb(
        "searchplayers.php", {"p": player_name}, SPORTSDB_SEARCH_TTL
    )
    rows = search.get("player")
    if rows is None:
        return [], "", "Игрок не найден в TheSportsDB; личные награды не подтверждены."
    if not isinstance(rows, list):
        raise _PersonalError("TheSportsDB вернул некорректный ответ поиска.")
    player_id = _sportsdb_identity(player_name, birth, rows)
    if player_id is None:
        return [], "", "Не удалось однозначно найти игрока в TheSportsDB."
    honours = await _sportsdb(
        "lookuphonours.php", {"id": player_id}, SPORTSDB_HONOURS_TTL
    )
    records = honours.get("honours")
    if records is None:
        return [], f"https://www.thesportsdb.com/player/{player_id}", (
            "В доступном ответе TheSportsDB личные награды не найдены. Данные могут быть неполными."
        )
    if not isinstance(records, list):
        raise _PersonalError("TheSportsDB вернул некорректный список наград.")
    awards = _parse_sportsdb_individual(records)
    return awards, f"https://www.thesportsdb.com/player/{player_id}", (
        "" if awards else "В доступном ответе TheSportsDB личные награды не найдены. Данные могут быть неполными."
    )


async def get_honours(player_name, *, birth=None, country=None):
    """Team wins: API-Football; personal awards: live TheSportsDB.

    Both sources operate independently. No hardcoded winners, no backup data.
    """
    result = {
        "team": [], "individual": _Awards(), "source": "", "note": "",
        "individual_source": "", "individual_note": "",
    }
    explicit_birth = _birth_date(birth)
    explicit_country = _norm(country)
    if not explicit_birth or not explicit_country:
        archived_birth, archived_country = _archive_identity(player_name)
        explicit_birth = explicit_birth or archived_birth
        explicit_country = explicit_country or archived_country

    # Individual awards load independently from the API-Football quota.
    try:
        personal, personal_source, personal_note = await _get_personal_awards(
            player_name, explicit_birth
        )
        result["individual"] = _Awards(personal, source=personal_source, note=personal_note)
        result["individual_source"] = personal_source
        result["individual_note"] = personal_note
    except _PersonalError as exc:
        result["individual_note"] = str(exc)
        result["individual"].note = str(exc)
    except (ValueError, TypeError, sqlite3.Error, OSError):
        result["individual_note"] = "Не удалось получить личные награды из TheSportsDB."
        result["individual"].note = result["individual_note"]

    load_dotenv(ROOT / ".env")
    key = os.getenv("FOOTBALL_API_KEY", "").strip()
    if not key:
        result["note"] = "Не настроен API-Football: командные трофеи не загружены."
        return result
    try:
        player_id = await _player_id(
            player_name, key, birth=explicit_birth, country=explicit_country
        )
        if player_id is None:
            result["note"] = "Не удалось однозначно найти этого футболиста в API-Football."
            return result
        response = await _api("trophies", {"player": player_id}, key)
        result["team"] = _parse_team_wins(response["response"])
        result["source"] = SOURCE
        if not result["team"]:
            result["note"] = ("В API-Football нет подтверждённых командных побед "
                              "для найденного игрока. Данные источника могут быть неполными.")
    except _APIError as error:
        result["note"] = str(error)
    except (ValueError, TypeError, sqlite3.Error, OSError):
        result["note"] = "Не удалось загрузить командные трофеи из API-Football."
    return result
