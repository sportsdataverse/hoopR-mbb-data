"""Generate the per-dataset documentation (spec D40/D43).

Answers, for every dataset: **what builds it, where it is published, what is
in it, and when it last ran.** Ported from the shipped
``hoopR-nba-stats-data/python/nba_data_build/docs.py`` pattern, scoped down
to what this repo actually has:

* This package has no ``models.py`` (pydantic schema declarations), and
  ``column_descriptions.yaml`` covers only the three derived datasets, pbp's score columns and
  player_season_stats' ``stat_source`` -- the rest is its own deferred phase (spec D39 / column-description
  authoring), not something to fabricate here.
  Column tables are therefore derived from a REAL committed parquet found
  under ``mbb/**/parquet/`` rather than a hand-declared schema, and a
  description cell without a text is empty (an honest TODO, not an invented
  sentence -- same philosophy as the reference).
* ``config.REGISTRY`` (``mbb_data_build.config``) drives PAGES
  directly -- there is no separate ``reshape.datasets`` module here.
* No stage-99 schedule master: ``config.py`` documents that MBB has no
  master-schedule / games-in-repo artifact (unlike NBA), so there is no
  MASTERS section.

**Not wired into the CI drift gate.** ``tests.yml`` sparse-checks out
``python tests scripts R pyproject.toml uv.lock`` -- no ``mbb/`` -- so a
``--check`` run in CI would compare real locally-generated column tables
against permanently-placeholder ones and redden on every push. Regenerate
by hand (``uv run python -m mbb_data_build.docs``) after a schema or
registry change until a small committed schema fixture makes offline
``--check`` meaningful.

Example:
    Regenerate everything::

        uv run python -m mbb_data_build.docs

    Fail if anything is stale (run locally, where mbb/ is checked out)::

        uv run python -m mbb_data_build.docs --check --no-live
"""

from __future__ import annotations

import argparse
import json
import subprocess
from functools import lru_cache
from pathlib import Path

import polars as pl
import yaml

from mbb_data_build.config import FIRST_SEASON, REGISTRY, DatasetSpec

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = REPO_ROOT / "docs" / "datasets"
RELEASE_REPO = "sportsdataverse/sportsdataverse-data"
RELEASE_URL = f"https://github.com/{RELEASE_REPO}/releases/tag"

BEGIN = "<!-- BEGIN GENERATED: datasets -->"
END = "<!-- END GENERATED: datasets -->"

#: dataset key -> the numbered creation script that builds it (build order,
#: not necessarily daily run order -- see CLAUDE.md "Release Tags" table).
BUILDER: dict[str, str] = {
    "pbp": "python/espn_mbb_01_pbp_creation.py",
    "team_box": "python/espn_mbb_02_team_box_creation.py",
    "player_box": "python/espn_mbb_03_player_box_creation.py",
    "rosters": "python/espn_mbb_04_rosters_creation.py",
    "player_season_stats": "python/espn_mbb_05_player_season_stats_creation.py",
    "team_season_stats": "python/espn_mbb_06_team_season_stats_creation.py",
    "standings": "python/espn_mbb_07_standings_creation.py",
    "game_rosters": "python/espn_mbb_09_game_rosters_creation.py",
    "officials": "python/espn_mbb_10_officials_creation.py",
    # Crosswalks: name the builder that ACTUALLY runs. All three are Python
    # now -- 11 was the last holdout, unblocked once sdv-py bundled KenPom's
    # public team directory (the join never needed the paid ratings feed).
    "team_crosswalk": "python/espn_mbb_11_team_crosswalk_creation.py",
    "schedule_crosswalk": "python/espn_mbb_12_schedule_crosswalk_creation.py",
    "player_crosswalk": "python/espn_mbb_13_player_crosswalk_creation.py",
    "schedules": "python/espn_mbb_14_schedules_creation.py",
    "shots": "python/espn_mbb_15_shots_creation.py",
    "player_core": "python/espn_mbb_16_player_core_creation.py",
    "rolling_windows": "python/espn_mbb_17_rolling_windows_creation.py",
    "metric_curves": "python/espn_mbb_18_metric_curves_creation.py",
    "percentiles": "python/espn_mbb_19_percentiles_creation.py",
}

#: Every documented page: exactly the registry's datasets.
PAGES: tuple[str, ...] = tuple(REGISTRY)

AUTOMATION = (
    "`.github/workflows/daily_mbb.yml` -- daily cron, running "
    "`scripts/daily_mbb_data_processor.sh` (the single entrypoint). "
    "`-l python` is the default and builds via `mbb_data_build`; `-l R` is "
    "the retained rollback path over the R creation scripts."
)
AUTOMATION_DERIVED = (
    "`.github/workflows/daily_mbb.yml` -- the daily `-l python` run builds and publishes this "
    "dataset, unless the repository variable `SDV_PUBLISH_DERIVED` is `0`. "
    "`scripts/daily_mbb_data_processor.sh -l derived` (the workflow's `derived_only` input) "
    "builds and publishes past seasons. There is no R version."
)

assert set(BUILDER) == set(REGISTRY), "BUILDER must cover exactly the registry's datasets"

#: dataset -> what a reader has to know before using it, shown at the top of its page.
NOTES: dict[str, str] = {
    "rosters": (
        "ESPN's roster endpoint only answers with today's roster. A season captured while it "
        "was current holds that roster. An earlier season is built from its game rosters: one"
        " row per team and player listed for at least one game, so a player listed by two "
        "schools has a row for each (11 players in 2025), and a player who was never on a "
        "game roster may have none. Left out: players ESPN lists without an id, and three or "
        "more players a team lists in the same single game and who never play for it, which "
        "is how ESPN files another team's squad by mistake (32 rows in 2025). In such a "
        "season `age`, `experience_years`, `experience_display_value` (the class year) and "
        "the `status_*` columns are null, because ESPN only knows today's values. Birth dates"
        " are missing for most players since 2019 (97% in 2025), heights and team logos for "
        "many at smaller schools, and nearly all of 2003 has no bio or team colors."
    ),
    "rolling_windows": (
        "Shooting form: each player's field-goal percentage (all attempts, and threes) over the "
        "last 50 and 200 attempts, next to the 50 or 200 before them, the form at the start of the "
        "season and the player's career. Seasons from 2006; attempts from earlier seasons count "
        "toward the windows and the career. Division I shooters only."
    ),
    "metric_curves": (
        "Field-goal percentage by shot distance, in feet, for the league, each Division I team and "
        "each player. Built from the stats.ncaa.org shot charts (`ncaa_mbb_shots`), seasons from "
        "2019."
    ),
    "percentiles": (
        "The 1st to 99th percentile of Division I team-game rates in a season, one row per "
        "percentile. Each column is ranked on its own, so a row is not one team's game. For "
        "turnover rate, low is good. Seasons from 2005."
    ),
}

#: dataset -> (R loader, Python loader) that reads its release. R names are
#: hoopR's exported `load_mbb_*()`; Python names are sportsdataverse-py's
#: generated loaders (`tools/codegen/endpoints/releases.yaml`, matched on tag
#: + file stem). Unlike `config.PKG_FUNCTION` (the per-TAG sidecar string),
#: this names the loader per DATASET.
LOADERS: dict[str, tuple[str, str]] = {
    "pbp": ("hoopR::load_mbb_pbp()", "sportsdataverse.mbb.load_mbb_pbp()"),
    "team_box": ("hoopR::load_mbb_team_box()", "sportsdataverse.mbb.load_mbb_team_boxscore()"),
    "player_box": (
        "hoopR::load_mbb_player_box()",
        "sportsdataverse.mbb.load_mbb_player_boxscore()",
    ),
    "rosters": ("hoopR::load_mbb_rosters()", "sportsdataverse.mbb.load_mbb_rosters()"),
    "player_season_stats": (
        "hoopR::load_mbb_player_stats()",
        "sportsdataverse.mbb.load_mbb_player_season_stats()",
    ),
    "team_season_stats": (
        "hoopR::load_mbb_team_stats()",
        "sportsdataverse.mbb.load_mbb_team_season_stats()",
    ),
    "standings": ("hoopR::load_mbb_standings()", "sportsdataverse.mbb.load_mbb_standings()"),
    "game_rosters": (
        "hoopR::load_mbb_game_rosters()",
        "sportsdataverse.mbb.load_mbb_game_rosters()",
    ),
    "officials": ("hoopR::load_mbb_officials()", "sportsdataverse.mbb.load_mbb_officials()"),
    "team_crosswalk": (
        "hoopR::load_mbb_team_crosswalk()",
        "sportsdataverse.mbb.load_mbb_team_crosswalk()",
    ),
    "schedule_crosswalk": (
        "hoopR::load_mbb_schedule_crosswalk()",
        "sportsdataverse.mbb.load_mbb_schedule_crosswalk()",
    ),
    "player_crosswalk": (
        "hoopR::load_mbb_player_crosswalk()",
        "sportsdataverse.mbb.load_mbb_player_crosswalk()",
    ),
    "schedules": ("hoopR::load_mbb_schedule()", "sportsdataverse.mbb.load_mbb_schedule()"),
    "shots": ("hoopR::load_mbb_shots()", "sportsdataverse.mbb.load_mbb_shots()"),
    "player_core": ("hoopR::load_mbb_player_core()", "sportsdataverse.mbb.load_mbb_player_core()"),
    "rolling_windows": (
        "hoopR::load_mbb_rolling_windows()",
        "sportsdataverse.mbb.load_mbb_rolling_windows()",
    ),
    "metric_curves": (
        "hoopR::load_ncaa_mbb_metric_curves()",
        "sportsdataverse.mbb.load_ncaa_mbb_metric_curves()",
    ),
    "percentiles": (
        "hoopR::load_mbb_percentiles()",
        "sportsdataverse.mbb.load_mbb_percentiles()",
    ),
}
assert set(LOADERS) == set(REGISTRY), "LOADERS must cover exactly the registry's datasets"

#: Datasets whose loaders are not in a hoopR / sportsdataverse-py version yet: they follow the
#: first published files. Drop a name here when its loaders ship.
LOADERS_PENDING = frozenset({"rolling_windows", "metric_curves", "percentiles"})

_TEAM = "ESPN team id; the same id in every ESPN dataset here (joins `team_id`)."
#: id column -> what it joins to. A page lists the ones its schema carries, so
#: the section follows the columns instead of going stale beside them.
JOIN_KEYS: dict[str, str] = {
    "game_id": (
        "ESPN game id. `schedules` has one row per game; `pbp`, `shots`, `team_box`, "
        "`player_box`, `game_rosters` and `officials` key on it. "
        "`schedule_crosswalk.espn_game_id` maps it to KenPom / Fox / Yahoo game ids."
    ),
    "team_id": (
        "ESPN team id. Shared by every ESPN dataset here; "
        "`team_crosswalk.espn_team_id` maps it to Fox / Yahoo team ids."
    ),
    "athlete_id": (
        "ESPN athlete id. `player_core` holds identity + bio; `player_box`, `rosters`, "
        "`player_season_stats` and `game_rosters` key on it. "
        "`player_crosswalk.espn_athlete_id` maps it to KenPom / Fox / Yahoo player ids."
    ),
    "opponent_team_id": _TEAM,
    "home_team_id": _TEAM,
    "away_team_id": _TEAM,
    "home_id": _TEAM,
    "away_id": _TEAM,
    "current_team_id": _TEAM,
    "espn_team_id": _TEAM,
    "home_espn_team_id": _TEAM,
    "away_espn_team_id": _TEAM,
    "espn_game_id": "ESPN game id; joins `game_id`.",
    "espn_athlete_id": "ESPN athlete id; joins `athlete_id`.",
}
#: (dataset, column) overrides, for the derived datasets whose ids are TEXT.
_DATASET_JOIN_KEYS: dict[tuple[str, str], str] = {
    ("rolling_windows", "entity_id"): (
        "ESPN athlete id as text; cast it to an integer to join `athlete_id`."
    ),
    ("rolling_windows", "team_id"): (
        "ESPN team id as text; cast it to an integer to join `team_id`."
    ),
    ("metric_curves", "entity_id"): (
        "ESPN team id as text on a team row. On a player row, the stats.ncaa.org player id: it is "
        "new every season, and `player_crosswalk.ncaa_player_id` maps it to ESPN."
    ),
    ("metric_curves", "team_id"): (
        "ESPN team id as text; cast it to an integer to join `team_id`."
    ),
}
#: Provider-prefixed crosswalk ids, matched by prefix.
_JOIN_PREFIXES = (
    ("kp_", "KenPom id (hoopR-kp-data)."),
    ("fox_", "Fox Sports id."),
    ("yahoo_", "Yahoo Sports id."),
)


def _parquets(spec: DatasetSpec) -> list[Path]:
    """Every committed ``{stem}_{season}.parquet`` on disk, oldest path first.

    Recursive glob rather than ``mbb/{spec.dataset}/parquet/`` because the R
    crosswalk scripts commit under a shared ``mbb/crosswalk/`` directory that
    doesn't match ``spec.dataset`` -- a pre-existing R/Python path divergence
    this module works around rather than papers over.

    The season is matched as FOUR DIGITS, not ``*``: ``schedules``' stem
    (``mbb_schedule``) is a prefix of the schedule crosswalk's
    (``mbb_schedule_crosswalk``), so a bare ``*`` made
    ``mbb_schedule_crosswalk_2026.parquet`` render as a ``crosswalk_2026``
    season of the schedules dataset.
    """
    return sorted(REPO_ROOT.glob(f"mbb/**/parquet/{spec.stem}_[0-9][0-9][0-9][0-9].parquet"))


def _latest_parquet(spec: DatasetSpec) -> Path | None:
    """The newest committed ``{stem}_{season}.parquet`` on disk, if any."""
    hits = _parquets(spec)
    return hits[-1] if hits else None


@lru_cache(maxsize=None)
def _schema(dataset: str) -> pl.Schema | None:
    spec = REGISTRY[dataset]
    path = _latest_parquet(spec)
    if path is None:
        return _contract_schema(dataset)
    try:
        return pl.scan_parquet(path).collect_schema()
    except Exception:
        return None


def _contract_schema(dataset: str) -> pl.Schema | None:
    """The columns sdv-py promises for a derived dataset, for use before a season is committed."""
    if dataset == "rolling_windows":
        from sportsdataverse.analytics.rolling_windows import OUTPUT_SCHEMA

        return pl.Schema({**OUTPUT_SCHEMA, "id_source": pl.Utf8})
    if dataset == "metric_curves":
        from sportsdataverse.analytics.metric_curves import OUTPUT_SCHEMA

        return pl.Schema(OUTPUT_SCHEMA)
    if dataset == "percentiles":
        from sportsdataverse.analytics.basketball_percentiles import PERCENTILES_SCHEMA

        return pl.Schema(PERCENTILES_SCHEMA)
    return None


def release_status(tag: str, *, live: bool) -> dict[str, str]:
    """Last-published info for a release tag. Empty when offline or missing."""
    if not live:
        return {}
    try:
        out = subprocess.run(
            ["gh", "release", "view", tag, "--repo", RELEASE_REPO, "--json", "publishedAt,assets"],
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        if out.returncode != 0:
            return {}
        data = json.loads(out.stdout)
        assets = data.get("assets") or []
        updated = max((a.get("updatedAt") or "" for a in assets), default="")
        return {
            "published": updated[:10],
            "created": (data.get("publishedAt") or "")[:10],
            "assets": str(len(assets)),
        }
    except Exception:
        return {}


def column_table(dataset: str) -> str:
    """The ``col_name | type | description`` table for one dataset.

    ``column_descriptions.yaml`` holds texts for the derived datasets, pbp's score columns and stat_source only
    (spec D39/D40 authoring of the rest is separate follow-up work); an empty
    cell here is the honest state, not a placeholder bug.
    """
    schema = _schema(dataset)
    if schema is None:
        return "_No committed parquet found locally to derive a schema from._\n"
    path = Path(__file__).with_name("column_descriptions.yaml")
    texts = yaml.safe_load(path.read_text(encoding="utf-8"))
    lines = ["| col_name | type | description |", "|---|---|---|"]
    for name, dtype in schema.items():
        text = texts.get(f"{dataset}.{name}", "")
        lines.append(f"| `{name}` | {dtype} | {text} |" if text else f"| `{name}` | {dtype} | |")
    return "\n".join(lines) + "\n"


def load_table(dataset: str) -> str:
    """The R + Python loader that reads this dataset's release."""
    r_loader, py_loader = LOADERS[dataset]
    table = f"| | |\n|---|---|\n| **R** | `{r_loader}` |\n| **Python** | `{py_loader}` |\n"
    if dataset in LOADERS_PENDING:
        table += (
            "\nThese loaders are in the GitHub versions of hoopR and sportsdataverse; "
            "they reach CRAN and PyPI with the next releases.\n"
        )
    return table


def _join_target(dataset: str, column: str) -> str | None:
    if (dataset, column) in _DATASET_JOIN_KEYS:
        return _DATASET_JOIN_KEYS[dataset, column]
    if column in JOIN_KEYS:
        return JOIN_KEYS[column]
    if column.endswith("_id"):
        return next((text for prefix, text in _JOIN_PREFIXES if column.startswith(prefix)), None)
    return None


def join_table(dataset: str) -> str:
    """The id columns this dataset carries and what each joins to."""
    schema = _schema(dataset)
    if schema is None:
        return "_No committed parquet found locally to derive a schema from._\n"
    rows = [
        f"| `{name}` | {target} |" for name in schema if (target := _join_target(dataset, name))
    ]
    if not rows:
        return "_No id columns._\n"
    return "\n".join(["| column | joins to |", "|---|---|", *rows]) + "\n"


def coverage_table(dataset: str) -> str:
    """Per-season row counts, read straight off the committed parquet tree."""
    spec = REGISTRY[dataset]
    hits = _parquets(spec)
    if not hits:
        return (
            f"_Coverage is tracked per release asset on "
            f"[`{spec.tag}`]({RELEASE_URL}/{spec.tag})._\n"
        )
    lines = ["| season | rows |", "|---:|---:|"]
    for path in hits:
        season = path.stem.removeprefix(f"{spec.stem}_")
        try:
            rows = pl.scan_parquet(path).select(pl.len()).collect().item()
        except Exception:
            rows = "?"
        lines.append(
            f"| {season} | {rows:,} |" if isinstance(rows, int) else f"| {season} | {rows} |"
        )
    return "\n".join(lines) + "\n"


def dataset_page(dataset: str, *, live: bool) -> str:
    spec = REGISTRY[dataset]
    status = release_status(spec.tag, live=live)
    note = f"\n{NOTES[dataset]}\n" if dataset in NOTES else ""
    return f"""# `{dataset}`
{note}
`{spec.reshaper}` reshaper -- release tag [`{spec.tag}`]({RELEASE_URL}/{spec.tag}).

| | |
|---|---|
| **Builder** | [`{BUILDER[dataset]}`]({"../../" + BUILDER[dataset]}) |
| **Release tag** | [`{spec.tag}`]({RELEASE_URL}/{spec.tag}) |
| **File stem** | `{spec.stem}_{{season}}.{{parquet,csv,rds}}` |
| **Manifested** | {"yes" if spec.manifest_endpoint else "no (no load_mbb_*_manifest() loader yet)"} |
| **Last published** | {status.get("published") or "—"} (newest release asset) |
| **Tag created** | {status.get("created") or "—"} |
| **Release assets** | {status.get("assets") or "—"} |

## Load it

{load_table(dataset)}
## Join keys

{join_table(dataset)}
## Automation

{AUTOMATION_DERIVED if dataset in FIRST_SEASON else AUTOMATION}

## Columns

{column_table(dataset)}
## Coverage

{coverage_table(dataset)}"""


def summary_table(*, live: bool) -> str:
    """The block embedded in README.md and CLAUDE.md."""
    lines = [
        "| Script | Dataset | Release tag | Last published |",
        "|---|---|---|---|",
    ]
    for dataset in sorted(PAGES, key=lambda k: BUILDER[k]):
        spec = REGISTRY[dataset]
        builder = BUILDER[dataset]
        status = release_status(spec.tag, live=live)
        lines.append(
            f"| [`{builder}`]({builder}) "
            f"| [`{dataset}`](docs/datasets/{dataset}.md) "
            f"| [`{spec.tag}`]({RELEASE_URL}/{spec.tag}) "
            f"| {status.get('published', '—')} |"
        )
    return "\n".join(lines)


#: Lines whose values move on every publish/data commit; the drift comparison
#: ignores them so a daily run cannot red an unrelated PR.
_VOLATILE = ("**Last published**", "**Tag created**", "**Release assets**")


def _without_status(text: str) -> str:
    kept: list[str] = []
    for line in text.splitlines():
        if any(marker in line for marker in _VOLATILE):
            continue
        if line.startswith("| [`") and line.count("|") >= 5:
            line = "|".join(line.split("|")[:-2]) + "|"
        kept.append(line)
    return "\n".join(kept)


def _replace_block(text: str, block: str) -> str:
    if BEGIN not in text or END not in text:
        return text.rstrip() + f"\n\n## Datasets\n\n{BEGIN}\n{block}\n{END}\n"
    head, _, rest = text.partition(BEGIN)
    _, _, tail = rest.partition(END)
    return f"{head}{BEGIN}\n{block}\n{END}{tail}"


def generate(*, check: bool = False, live: bool = True) -> int:
    """Write (or verify) every generated doc. Returns 0 when in sync."""
    stale: list[str] = []
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    wanted: dict[Path, str] = {DOCS_DIR / f"{d}.md": dataset_page(d, live=live) for d in PAGES}
    block = summary_table(live=live)
    for name in ("README.md", "CLAUDE.md"):
        path = REPO_ROOT / name
        if path.exists():
            wanted[path] = _replace_block(path.read_text(encoding="utf-8"), block)

    for path, content in wanted.items():
        raw = path.read_bytes() if path.exists() else None
        current = raw.decode("utf-8") if raw is not None else None
        # README.md/CLAUDE.md are pre-existing CRLF files on this repo; match
        # whatever line ending the file already has so the diff is the
        # generated block, not every line in the file.
        if raw is not None and b"\r\n" in raw:
            content = content.replace("\n", "\r\n")
        if current == content:
            continue
        if check:
            if current is not None and _without_status(current) == _without_status(content):
                continue
            stale.append(str(path.relative_to(REPO_ROOT)))
        else:
            path.write_text(content, encoding="utf-8", newline="")

    if check and stale:
        print("::error ::generated docs are stale; run `uv run python -m mbb_data_build.docs`")
        for item in stale:
            print(f"  {item}")
        return 1
    if not check:
        print(f"wrote {len(wanted)} generated file(s)")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate per-dataset documentation.")
    parser.add_argument("--check", action="store_true", help="Fail if anything is stale")
    parser.add_argument(
        "--no-live",
        action="store_true",
        help="Skip `gh release view` (offline; status columns render as em dashes)",
    )
    args = parser.parse_args(argv)
    return generate(check=args.check, live=not args.no_live)


if __name__ == "__main__":
    raise SystemExit(main())
