from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import io
from mbb_data_build.config import REGISTRY


def test_write_dataset_emits_parquet_and_plain_csv(tmp_path):
    df = pl.DataFrame({"game_id": [1, 2], "score": [70, 65]})
    spec = REGISTRY["rosters"]  # write_tree_csv=True, plain .csv
    paths = io.write_dataset(df, spec, 2025, base=tmp_path)
    names = sorted(p.name for p in paths)
    # rds is emitted alongside the parquet in the SAME pass: it is
    # hoopR::load_*'s only read path, and leaving it to a separate step is
    # what let the two drift (NBA published fresh parquet against a
    # 3-day-stale rds after the python cutover).
    assert names == ["rosters_2025.csv", "rosters_2025.parquet", "rosters_2025.rds"]
    assert (tmp_path / "rosters" / "parquet" / "rosters_2025.parquet").exists()
    assert (tmp_path / "rosters" / "csv" / "rosters_2025.csv").exists()
    assert (tmp_path / "rosters" / "rds" / "rosters_2025.rds").exists()


def test_write_dataset_skips_tree_csv_for_write_tree_csv_false(tmp_path):
    # MBB/MBB delta: pbp/team_box/player_box never commit a local csv (R's
    # fwrite lines for these are commented out) -- only the parquet is written.
    df = pl.DataFrame({"game_id": [1]})
    spec = REGISTRY["team_box"]
    assert spec.write_tree_csv is False
    paths = io.write_dataset(df, spec, 2025, base=tmp_path)
    # ... but the rds is NOT optional -- write_tree_csv only gates the csv.
    assert [p.name for p in paths] == ["team_box_2025.parquet", "team_box_2025.rds"]
    assert not (tmp_path / "team_box" / "csv").exists()
    assert (tmp_path / "team_box" / "rds" / "team_box_2025.rds").exists()


def test_no_manifest_for_datasets_r_does_not_manifest(tmp_path):
    # R manifests exactly the per-entity/season datasets; team_box is not one
    # of them -- writing (and publishing) a manifest for it would create an
    # asset nothing reads.
    spec = REGISTRY["team_box"]
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    assert not io.manifest_path(spec, tmp_path).exists()


def test_manifest_is_an_append_log_with_source_endpoint(tmp_path):
    spec = REGISTRY["standings"]  # one of the manifested datasets
    io.write_dataset(pl.DataFrame({"team_id": [1]}), spec, 2025, base=tmp_path)
    io.write_dataset(pl.DataFrame({"team_id": [1, 2, 3]}), spec, 2025, base=tmp_path)
    m = pl.read_csv(io.manifest_path(spec, tmp_path))
    # R fwrite(append=TRUE): one row per RUN, not per season.
    assert m.columns == ["season", "row_count", "generated_at_utc", "source_endpoint"]
    assert m.height == 2
    assert m["row_count"].to_list() == [1, 3]
    assert (
        m["source_endpoint"].to_list()
        == [
            "https://raw.githubusercontent.com/sportsdataverse/hoopR-mbb-raw/main/mbb/standings/json/2025.json"
        ]
        * 2
    )


def test_parquet_is_zstd19_with_1m_row_groups(tmp_path, monkeypatch):
    # NM-0391: the default zstd level put the full-season pbp over git's 100 MiB limit.
    import pyarrow.parquet as pq

    seen = []
    real = pl.DataFrame.write_parquet
    monkeypatch.setattr(
        pl.DataFrame, "write_parquet", lambda self, f, **kw: seen.append(kw) or real(self, f, **kw)
    )
    df = pl.DataFrame({"n": list(range(2_500_000)), "x": [1.5] * 2_500_000})
    paths = io.write_dataset(df, REGISTRY["pbp"], 2025, base=tmp_path)
    (path,) = [p for p in paths if p.suffix == ".parquet"]
    # parquet metadata does not record the zstd level, so assert what was asked for
    assert seen == [{"compression": "zstd", "compression_level": 19, "row_group_size": 1_000_000}]
    meta = pq.ParquetFile(path).metadata
    assert [meta.row_group(i).num_rows for i in range(meta.num_row_groups)] == [
        1_000_000,
        1_000_000,
        500_000,
    ]
    assert pl.read_parquet(path).equals(df)
    assert not list(path.parent.glob("*.tmp"))


def test_parquet_over_git_file_limit_raises_and_keeps_previous_file(tmp_path, monkeypatch):
    spec = REGISTRY["pbp"]
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    pq = tmp_path / "pbp" / "parquet" / "play_by_play_2025.parquet"
    rds = tmp_path / "pbp" / "rds" / "play_by_play_2025.rds"
    before = (pq.read_bytes(), rds.read_bytes())

    monkeypatch.setattr(io, "GIT_FILE_LIMIT", 10)
    with pytest.raises(io.FileTooLargeError, match="over GitHub's 10-byte file limit"):
        io.write_dataset(pl.DataFrame({"game_id": [1, 2, 3]}), spec, 2025, base=tmp_path)
    # the daily processor commits the tree on failure too: nothing new may land
    assert (pq.read_bytes(), rds.read_bytes()) == before
    assert not list(pq.parent.glob("*.tmp"))


def test_interrupted_parquet_write_leaves_no_tmp_and_keeps_previous_file(tmp_path, monkeypatch):
    # *.tmp is gitignored too, but a crash mid-write must not leave a partial file
    spec = REGISTRY["pbp"]
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    pq = tmp_path / "pbp" / "parquet" / "play_by_play_2025.parquet"
    before = pq.read_bytes()

    def boom(self, f, **kw):
        Path(f).write_bytes(b"partial")
        raise OSError("disk full")

    monkeypatch.setattr(pl.DataFrame, "write_parquet", boom)
    with pytest.raises(OSError, match="disk full"):
        io.write_dataset(pl.DataFrame({"game_id": [1, 2]}), spec, 2025, base=tmp_path)
    assert pq.read_bytes() == before
    assert not list(pq.parent.glob("*.tmp"))


def test_stale_tmp_from_a_killed_run_is_removed(tmp_path):
    spec = REGISTRY["pbp"]
    pq_dir = tmp_path / "pbp" / "parquet"
    pq_dir.mkdir(parents=True)
    stale = pq_dir / "play_by_play_2025.parquet.99999.tmp"
    stale.write_bytes(b"partial")
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    assert not stale.exists()
    assert (pq_dir / "play_by_play_2025.parquet").exists()
