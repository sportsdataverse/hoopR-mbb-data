"""Read the hoopR-mbb-raw tree — from a sibling checkout OR over HTTP.

The Python producer prefers the sibling checkout on disk (sdv-build-data
convention), but the raw repo is large -- far beyond any CI runner -- so
``raw_root`` may instead be the ``raw.githubusercontent.com`` base URL
(exactly what the R pipeline always read). Game payloads live at
``{raw_root}/mbb/json/final/{game_id}.json``; the per-season schedule at
``{raw_root}/mbb/schedules/parquet/mbb_schedule_{season}.parquet``.

HTTP mode details: per-game/per-entity JSON is cached under
``$HOOPR_MBB_CACHE`` (default ``.mbb_raw_cache``, gitignored) so the dataset
builds don't re-fetch the same payloads; the season schedule is fetched fresh
every call (its ``game_json``/status flags change daily); directory listings
use the GitHub contents API (PAT-aware via ``GITHUB_PAT``/``GH_TOKEN``),
mirroring the R scripts' ``list_*_ids`` -- including their 1000-entries-per-
directory API cap (no pagination).
"""

from __future__ import annotations

import io
import json
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from mbb_data_build import raw_git
from mbb_data_build.config import RAW_ROOT_ENV

_RAW_REPO_API = "https://api.github.com/repos/sportsdataverse/hoopR-mbb-raw/contents"


def build_workers() -> int:
    """Thread-pool size for the per-game/per-entity read+reshape fan-out.

    The reads are I/O-bound (HTTP over raw.githubusercontent, or disk), so a
    thread pool overlaps them -- the dominant cost of an HTTP-mode CI build.
    Tunable via ``HOOPR_MBB_BUILD_WORKERS`` (default 16).
    """
    try:
        return max(1, int(os.environ.get("HOOPR_MBB_BUILD_WORKERS", "16")))
    except ValueError:
        return 16


def parallel_map(fn, items):
    """Map ``fn`` over ``items`` with a thread pool; results in INPUT order.

    Input-order results keep the downstream ``concat`` (+ its stable sort)
    byte-identical to the sequential build -- parallelism is a pure speedup.
    """
    items = list(items)
    raw_git.expect(items)
    if len(items) <= 1:
        return [fn(x) for x in items]
    with ThreadPoolExecutor(max_workers=min(build_workers(), len(items))) as ex:
        return list(ex.map(fn, items))


def _resolve_root(explicit: str | Path | None) -> Path | str:
    """Resolve the hoopR-mbb-raw root (arg > env): a local Path or a base URL."""
    val = explicit or os.environ.get(RAW_ROOT_ENV)
    if not val:
        raise RuntimeError(
            f"set {RAW_ROOT_ENV} to the hoopR-mbb-raw checkout root or its "
            f"raw.githubusercontent base URL, or pass raw_root="
        )
    if isinstance(val, str) and val.startswith(("http://", "https://")):
        return val.rstrip("/")
    return Path(val)


def raw_root(explicit: str | Path | None = None) -> Path | str:
    """Resolve the hoopR-mbb-raw root (arg > env): a local Path or a base URL."""
    return _resolve_root(explicit)


class RawFetchError(RuntimeError):
    """A raw read that FAILED (retries exhausted, 403/429/5xx, a reset): the answer is unknown, not "absent"."""


#: Attempts per URL (1 + retries); ``HOOPR_MBB_HTTP_ATTEMPTS`` overrides.
_HTTP_ATTEMPTS = 5
#: Backoff before attempt n+1 is min(2**n, _BACKOFF_CAP) seconds; a server's Retry-After is honoured up to this cap.
_BACKOFF_CAP = 30.0
_RETRY_AFTER_CAP = 120.0
_sleep = time.sleep  # tests replace it
#: A throttled API read (429, a rate-limit 403) may go on past ``_HTTP_ATTEMPTS``, up to this many attempts, unless
#: ``HOOPR_MBB_HTTP_ATTEMPTS`` sets the number. A raw file goes to git instead (raw_git). raw.githubusercontent throttles single reads while the others
#: pass: the women's daily build got five 429s in a row on 1 to 2 of 2,622 games on 2026-12-24 and failed twice.
_THROTTLE_ATTEMPTS = 10
#: Extra throttled attempts one process may spend, so an address that is refused outright still fails in minutes.
_THROTTLE_EXTRA_BUDGET = 200
_throttle_lock = threading.Lock()
_throttle_extra_used = 0


def _take_throttle_extra() -> bool:
    """Spend one extra throttled attempt from the process budget; False when it is used up."""
    global _throttle_extra_used
    with _throttle_lock:
        if _throttle_extra_used >= _THROTTLE_EXTRA_BUDGET:
            return False
        _throttle_extra_used += 1
        return True


def _attempts() -> int:
    try:
        return max(1, int(os.environ.get("HOOPR_MBB_HTTP_ATTEMPTS", str(_HTTP_ATTEMPTS))))
    except ValueError:
        return _HTTP_ATTEMPTS


def _retry_delay(resp, attempt: int) -> float:
    """Seconds to wait before the next attempt: the server's Retry-After / rate-limit reset (capped), else backoff."""
    backoff = min(2.0**attempt, _BACKOFF_CAP)
    if resp is None:
        return backoff
    hdr = resp.headers.get("Retry-After")
    if hdr:
        try:
            return min(max(float(hdr), 0.0), _RETRY_AFTER_CAP)
        except ValueError:
            pass
    reset = resp.headers.get("X-RateLimit-Reset")
    if reset and resp.headers.get("X-RateLimit-Remaining") == "0":
        try:
            return min(max(float(reset) - time.time(), 0.0), _RETRY_AFTER_CAP)
        except ValueError:
            pass
    return backoff


def _is_rate_limited(resp) -> bool:
    """A 403 that is a rate limit (retry), not an entitlement refusal (do not)."""
    h = resp.headers
    return bool(h.get("Retry-After")) or h.get("X-RateLimit-Remaining") == "0" or "rate limit" in resp.text[:300].lower()


def _http_get_bytes(url: str) -> bytes | None:
    """GET ``url`` -> bytes; ``None`` only for a 404 (the file is absent).

    Transport errors (including a truncated body), 429, 5xx and rate-limit 403s are retried with
    backoff (``Retry-After`` honoured, capped at 120 s) up to ``HOOPR_MBB_HTTP_ATTEMPTS`` times;
    a throttled read (429, rate-limit 403) gets up to ``_THROTTLE_ATTEMPTS`` while that variable is
    unset and the process has ``_THROTTLE_EXTRA_BUDGET`` left, with jitter so the workers do not all
    come back at once. A raw.githubusercontent.com file is read with git instead
    (:mod:`mbb_data_build.raw_git`) once its ``HOOPR_MBB_HTTP_ATTEMPTS`` are used up, throttled or not, and
    after a few such files so is every later one in this process. When git fails too,
    when the attempts for any other URL are exhausted, and at once for any other status (a plain 403, 401,
    400), it raises :class:`RawFetchError`. A failed read is never reported as an absent one.
    """
    import requests

    if raw_git.refused(url):
        return _read_with_git(url, "raw.githubusercontent.com refused earlier files")
    headers: dict[str, str] = {}
    pat = os.environ.get("GITHUB_PAT") or os.environ.get("GH_TOKEN")
    if pat and url.startswith("https://api.github.com/"):
        headers["Authorization"] = f"token {pat}"
    attempts = _attempts()
    most = attempts if "HOOPR_MBB_HTTP_ATTEMPTS" in os.environ else _THROTTLE_ATTEMPTS
    last = "no attempt"
    has_git = raw_git.handles(url)  # git is quicker than the extra throttled attempts
    for attempt in range(most):
        resp = None
        throttled = False
        try:
            resp = requests.get(url, headers=headers, timeout=60)
            body = resp.content
            want = resp.headers.get("Content-Length")
            # Content-Length counts the ENCODED bytes, and ``resp.content`` is decoded: compare the two
            # only for an identity body, or every gzip-encoded 200 would read as truncated
            encoding = resp.headers.get("Content-Encoding", "identity").strip().lower()
            identity = encoding in ("", "identity")
            if (
                resp.status_code == 200
                and identity
                and want
                and want.isdigit()
                and len(body) != int(want)
            ):
                raise requests.exceptions.ChunkedEncodingError(f"truncated body: {len(body)} of {want} bytes")
        except requests.RequestException as e:
            last = f"{type(e).__name__}: {e}"
        else:
            code = resp.status_code
            if code == 200:
                return body
            if code == 404:
                return None
            last = f"HTTP {code}"
            throttled = code == 429 or (code == 403 and _is_rate_limited(resp))
            if not throttled and code < 500:
                raise RawFetchError(f"{url}: {last} (not retried)")
        done = attempt + 1
        if done == most or (done >= attempts and (has_git or not (throttled and _take_throttle_extra()))):
            break
        delay = _retry_delay(resp, attempt)
        _sleep(delay + random.uniform(0.0, 0.5) * min(2.0**attempt, _BACKOFF_CAP) if throttled else delay)
    failure = f"{last} after {done} attempts"
    if has_git:
        raw_git.note_refusal()
        return _read_with_git(url, failure)
    raise RawFetchError(f"{url}: {failure}")


def _read_with_git(url: str, why: str) -> bytes | None:
    """``url`` through git, ``None`` only for an absent file; :class:`RawFetchError` when git fails too."""
    try:
        return raw_git.read(url)
    except raw_git.GitReadError as e:
        raise RawFetchError(f"{url}: {why}, and {e}") from e


def _cache_root() -> Path:
    return Path(os.environ.get("HOOPR_MBB_CACHE", ".mbb_raw_cache"))


def _read_season_schedule(season: int, root: Path | str) -> pl.DataFrame | None:
    """The raw season schedule frame, from disk or fetched fresh over HTTP."""
    rel = f"mbb/schedules/parquet/mbb_schedule_{season}.parquet"
    if isinstance(root, Path):
        f = root / rel
        if not f.exists():
            return None
        src: Path | io.BytesIO = f
    else:
        body = _http_get_bytes(f"{root}/{rel}")
        if body is None:
            return None
        src = io.BytesIO(body)
    try:
        return pl.read_parquet(src)
    except (pl.exceptions.PolarsError, OSError) as e:
        # a schedule that is present but unreadable is a failed read, never an absent one
        raise RawFetchError(f"{root}/{rel}: unreadable schedule parquet: {type(e).__name__}: {e}") from e


#: A season schedule that lists games which started longer ago than this, none of them with a payload, is a
#: scraper outage and not an off-season day (the WNBA producer's rule: a null start counts as started).
STARTED_GRACE_HOURS = 36.0


def listed_game_ids(season: int, *, raw_root: str | Path | None = None) -> list[int] | None:
    """Game ids for ``season`` that have a final.json, or ``None`` if the schedule could not be read.

    ``None`` (the schedule file is absent) is distinct from ``[]`` (the schedule loaded and lists no
    ``game_json`` game); an HTTP failure raises :class:`RawFetchError`. See :func:`started_unlisted_games`.
    """
    df = _read_season_schedule(season, _resolve_root(raw_root))
    if df is None:
        return None
    df = df.filter(pl.col("game_json") == True)  # noqa: E712
    return df.get_column("game_id").cast(pl.Int64).to_list()


def started_unlisted_games(
    season: int, *, raw_root: str | Path | None = None, now: datetime | None = None
) -> list[int]:
    """Ids of scheduled games that started more than ``STARTED_GRACE_HOURS`` ago and have no ``game_json``.

    Non-empty on a schedule that lists no ``game_json`` game means the raw scraper is behind (mid-season),
    which must fail even under ``--allow-empty``. Postponed and canceled games are not counted; a null or
    unparseable start counts as started. ``[]`` for an absent schedule.
    """
    df = _read_season_schedule(season, _resolve_root(raw_root))
    if df is None:
        return []
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=STARTED_GRACE_HOURS)
    start = (
        pl.col("start_date").cast(pl.String).str.to_datetime(time_zone="UTC", strict=False)
        if "start_date" in df.columns
        else pl.lit(None, dtype=pl.Datetime(time_zone="UTC"))
    )
    status = pl.col("status_type_name") if "status_type_name" in df.columns else pl.lit("")
    ids = (
        df.filter((pl.col("game_json") != True) | pl.col("game_json").is_null())  # noqa: E712
        .filter(~status.fill_null("").is_in(["STATUS_POSTPONED", "STATUS_CANCELED"]))
        .filter(start.is_null() | (start < pl.lit(cutoff).dt.replace_time_zone("UTC")))
    )
    return ids.get_column("game_id").cast(pl.Int64).to_list()


def season_game_ids(season: int, *, raw_root: str | Path | None = None) -> list[int]:
    """Game ids for ``season`` that have a final.json (R: ``game_json == TRUE``); ``[]`` if unreadable."""
    return listed_game_ids(season, raw_root=raw_root) or []


def season_completed_game_ids(season: int, *, raw_root: str | Path | None = None) -> list[str]:
    """Completed-game ids for ``season`` (R ``list_game_ids`` in scripts 09/10).

    Unlike :func:`season_game_ids` this does NOT require ``game_json`` -- it
    filters to completed games (``status_type_completed`` truthy, with the
    ``status_type_name`` regex fallback) and returns ids as strings, matching
    the R producer's ``as.character(unique(game_id))``.
    """
    df = _read_season_schedule(season, _resolve_root(raw_root))
    if df is None or "game_id" not in df.columns:
        return []
    if "status_type_completed" in df.columns:
        df = df.filter(pl.col("status_type_completed") == True)  # noqa: E712
    elif "status_type_name" in df.columns:
        df = df.filter(
            pl.col("status_type_name")
            .str.to_uppercase()
            .str.contains("POSTPONED|CANCEL|SUSPENDED|FORFEIT")
            .fill_null(False)
            == False  # noqa: E712
        )
    ids = df.get_column("game_id").cast(pl.Int64).cast(pl.Utf8).unique(maintain_order=True)
    return [i for i in ids.to_list() if i]


def season_dir_ids(subdir: str, season: int, *, raw_root: str | Path | None = None) -> list[int]:
    """Numeric ids of the per-entity JSONs under ``mbb/{subdir}/json/{season}``.

    Mirrors the R scripts' GitHub-contents listing (alphabetical by file NAME,
    numeric names only). HTTP mode uses the contents API directly.
    """
    root = _resolve_root(raw_root)
    if isinstance(root, Path):
        d = root / "mbb" / subdir / "json" / str(season)
        if not d.is_dir():
            return []
        names = sorted(f.stem for f in d.glob("*.json"))
        return [int(n) for n in names if n.isdigit()]
    body = _http_get_bytes(f"{_RAW_REPO_API}/mbb/{subdir}/json/{season}")
    if body is None:
        return []
    try:
        listing = json.loads(body)
    except json.JSONDecodeError:
        return []
    if not isinstance(listing, list):
        return []
    stems = sorted(
        str(entry.get("name", "")).removesuffix(".json")
        for entry in listing
        if str(entry.get("name", "")).endswith(".json")
    )
    return [int(s) for s in stems if s.isdigit()]


def flat_dir_ids(subdir: str, *, raw_root: str | Path | None = None) -> list[int]:
    """Numeric ids of the per-entity JSONs under the FLAT ``mbb/{subdir}/json``
    (no ``{season}/`` partition) -- the shape of ``player_season_stats``,
    whose raw payload is the athlete's whole career (ESPN ignores the season
    query param), not a per-season file.
    """
    root = _resolve_root(raw_root)
    if isinstance(root, Path):
        d = root / "mbb" / subdir / "json"
        if not d.is_dir():
            return []
        names = sorted(f.stem for f in d.glob("*.json"))
        return [int(n) for n in names if n.isdigit()]
    body = _http_get_bytes(f"{_RAW_REPO_API}/mbb/{subdir}/json")
    if body is None:
        return []
    try:
        listing = json.loads(body)
    except json.JSONDecodeError:
        return []
    if not isinstance(listing, list):
        return []
    stems = sorted(
        str(entry.get("name", "")).removesuffix(".json")
        for entry in listing
        if str(entry.get("name", "")).endswith(".json")
    )
    return [int(s) for s in stems if s.isdigit()]


def read_final(
    game_id: int | str,
    *,
    raw_root: str | Path | None = None,
    subdir: str = "json/final",
) -> dict | None:
    """Read one game's raw JSON; ``None`` if absent/malformed (R tryCatch parity).

    ``subdir`` selects the raw subtree under ``mbb/`` -- ``"json/final"``
    (default), ``"game_rosters/json"`` (also backs officials -- MBB has no
    dedicated officials raw dir), or the season-scoped
    ``"team_rosters/json/{season}"`` / ``"standings/json"`` forms, or the FLAT
    ``"player_season_stats/json"`` (no season segment). HTTP mode caches each
    payload under ``$HOOPR_MBB_CACHE``.
    """
    root = _resolve_root(raw_root)
    rel = f"mbb/{subdir}/{game_id}.json"
    if isinstance(root, Path):
        f = root / rel
        if not f.exists():
            return None
        try:
            return json.loads(f.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None
    cached = _cache_root() / rel
    if cached.exists():
        try:
            return json.loads(cached.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None
    body = _http_get_bytes(f"{root}/{rel}")
    if body is None:
        return None
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return None
    try:
        cached.parent.mkdir(parents=True, exist_ok=True)
        cached.write_bytes(body)
    except OSError:
        pass  # cache is best-effort; the payload is already in hand
    return payload
