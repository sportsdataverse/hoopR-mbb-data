"""Dataset IO -- polars port of the R write + ``.append_manifest`` steps.

Writes ``{base}/{dataset}/parquet/{stem}_{season}.parquet`` and, for datasets
that write one (``spec.write_tree_csv``),
``{base}/{dataset}/csv/{stem}_{season}{csv_suffix}``. MBB never commits a
local csv for the per-game datasets (pbp/team_box/player_box) -- the R
``fwrite`` lines for those are commented out (only ``.rds``/``.parquet`` are
tree-committed); the release asset still ships a plain ``.csv``, generated
from the parquet at publish time (see ``publish._dataset_files``). Also
upserts the ``{league}_{dataset}_in_data_repo.csv`` manifest. ``.rds`` is R's
native format and is produced by the retained R serialize step (cutover); the
parity bar here is the parquet.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
from sportsdataverse._rds import write_rds

from mbb_data_build._logging import get_logger, human_size
from mbb_data_build.config import (
    RDS_ATTR_PREFIX,
    RDS_CLASS,
    RDS_TYPE_TEMPLATE,
    DatasetSpec,
)

_LEAGUE = "mbb"

# NM-0391 (owner: compress as hard as possible, no size guard). Polars' default zstd level
# wrote the full-season 2026 pbp (wp-enriched, 2.9M rows x 164 cols) at 121 MB, past git's
# 100 MiB push limit (GH001). Level 19 + 1M-row groups wrote it at 90.4 MiB; adding 16 MiB
# data pages writes it at 88.0 MiB, identical data, ~20 s per write. zstd 22 saves <0.1%
# for ~50% more time; pyarrow's writer and encodings were larger on the WBB twin.
PARQUET_WRITE_OPTS = {
    "compression": "zstd",
    "compression_level": 19,
    "row_group_size": 1_000_000,
    "data_page_size": 16 * 1024 * 1024,
}
# Warn as a growing season nears GitHub's 100 MiB file limit. No refusal here (owner,
# NM-0391): a file over the limit is written, and the processor's push fails on it (GH001).
GIT_FILE_WARN = 90 * 1024 * 1024


log = get_logger()


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def dataset_dir(spec: DatasetSpec, base: Path) -> Path:
    """Where this dataset's ``parquet/``/``rds/``/``csv/`` + manifest live.

    Almost always ``{base}/{dataset}``; the three crosswalks share one
    ``{base}/crosswalk`` dir (``spec.out_dir``), which their R scripts
    hard-code.
    """
    return base / (spec.out_dir or spec.dataset)


def manifest_path(spec: DatasetSpec, base: Path) -> Path:
    return dataset_dir(spec, base) / f"{_LEAGUE}_{spec.dataset}_in_data_repo.csv"


def _append_manifest(
    spec: DatasetSpec, season: int, row_count: int, base: Path, source_endpoint: str | None = None
) -> Path | None:
    """Append one run's row to the dataset's manifest log (R ``fwrite(append=TRUE)``).

    The tree file is an append LOG -- one row per run, not per season (the real
    committed manifests carry one row per historical run). ``publish`` is what
    collapses it to one row per season for the release asset. Rewriting the
    tree file as an upsert here would silently destroy that published history.

    The crosswalks are the exception (``spec.manifest_upsert``): one row per
    season IS their manifest contract, and blind-appending is precisely what
    left the committed ``mbb_player_crosswalk_in_data_repo.csv`` carrying nine
    2026 rows. A re-run replaces the season's row.

    ``source_endpoint`` overrides ``spec.manifest_endpoint`` for a season built from another source.
    """
    if spec.manifest_endpoint is None:
        return None  # R does not manifest this dataset; see DatasetSpec
    f = manifest_path(spec, base)
    f.parent.mkdir(parents=True, exist_ok=True)
    row = pl.DataFrame(
        {
            "season": [int(season)],
            "row_count": [int(row_count)],
            "generated_at_utc": [_utc_now_str()],
            "source_endpoint": [(source_endpoint or spec.manifest_endpoint).format(season=season)],
        }
    )
    if f.exists():
        row = pl.concat([pl.read_csv(f), row], how="diagonal_relaxed")
        if spec.manifest_upsert:
            row = row.unique(subset=["season"], keep="last", maintain_order=True).sort("season")
    # Atomic write: temp in the same dir + os.replace so a mid-write crash can't
    # truncate the append log (read-modify-write is otherwise not crash-safe).
    tmp = f.with_suffix(f.suffix + ".tmp")
    row.write_csv(tmp)
    os.replace(tmp, f)
    return f


def write_dataset(
    df: pl.DataFrame,
    spec: DatasetSpec,
    season: int,
    *,
    base: str | Path = "mbb",
    source_endpoint: str | None = None,
) -> list[Path]:
    """Write parquet (+ csv when ``spec.write_tree_csv``) + manifest for one
    dataset/season; return the written paths."""
    # Strict: a non-numeric id is a parser bug, not something to null out.
    df = df.with_columns(pl.col(c).cast(pl.Int32) for c in spec.int32_ids if c in df.columns)
    base = Path(base)
    root = dataset_dir(spec, base)
    pq_dir = root / "parquet"
    pq_dir.mkdir(parents=True, exist_ok=True)
    pq = pq_dir / f"{spec.stem}_{season}.parquet"
    # Temp + os.replace: a crashed write must never leave a partial file in the tree,
    # because the daily processor commits the tree whatever the build's exit code.
    for stale in pq_dir.glob(f"{pq.name}.*.tmp"):  # left by a killed run (OOM, SIGKILL)
        stale.unlink(missing_ok=True)
    tmp = pq.with_name(f"{pq.name}.{os.getpid()}.tmp")  # per-process: no shared temp
    try:
        df.write_parquet(tmp, **PARQUET_WRITE_OPTS)
        size = tmp.stat().st_size
        if size > GIT_FILE_WARN:
            log.warning(
                "%s is %s, within 10%% of GitHub's 100 MiB file limit", pq.name, human_size(size)
            )
        os.replace(tmp, pq)
    finally:
        tmp.unlink(missing_ok=True)  # a failed or interrupted write leaves no partial file
    paths = [pq]

    # .rds is hoopR::load_mbb_*'s ONLY read path -- written natively here, in
    # the same pass as the parquet, so the two can never drift apart. They did:
    # the python cutover left rds to a retained R step that nba/mbb never had,
    # so the parquet updated daily while the rds froze and every load_mbb_* user
    # was served stale data from a release that looked fresh.
    rds_dir = root / "rds"
    rds_dir.mkdir(parents=True, exist_ok=True)
    rds = rds_dir / f"{spec.stem}_{season}.rds"
    stamped = datetime.now(timezone.utc)
    write_rds(
        df,
        rds,
        cls=list(RDS_CLASS),
        # Attribute ORDER is the published contract (make_hoopR_data stamps its
        # pair first, sportsdataverse_save appends its own).
        attributes={
            f"{RDS_ATTR_PREFIX}_timestamp": stamped,
            f"{RDS_ATTR_PREFIX}_type": spec.rds_type
            or RDS_TYPE_TEMPLATE.format(dataset=spec.dataset),
            "sportsdataverse_type": spec.sdv_type or f"{spec.dataset} data",
            "sportsdataverse_timestamp": stamped,
        },
    )
    paths.append(rds)
    rds_note = f" + {rds.name} ({human_size(rds.stat().st_size)})"

    csv_note = ""
    if spec.write_tree_csv:
        csv_dir = root / "csv"
        csv_dir.mkdir(parents=True, exist_ok=True)
        csv = csv_dir / f"{spec.stem}_{season}{spec.csv_suffix}"
        df.write_csv(csv)
        paths.append(csv)
        csv_note = f" + {csv.name} ({human_size(csv.stat().st_size)})"
    manifest = _append_manifest(spec, season, df.height, base, source_endpoint)
    log.info(
        "wrote %s (%s)%s%s, %d rows x %d cols; manifest %s",
        pq,
        human_size(pq.stat().st_size),
        rds_note,
        csv_note,
        df.height,
        df.width,
        f"{manifest.name} appended" if manifest else "n/a (not manifested)",
    )
    return paths
