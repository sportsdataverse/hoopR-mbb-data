"""The daily processor skips a dataset whose tree input failed to rebuild in the same run.

A failed build leaves the previous run's parquet in place. team_box / player_box read the
season pbp for their second-chance columns, shots read the pbp, the schedule flags read the
pbp/box game ids, and player_core / player_season_stats read player_box: built anyway, they
would publish stale input as fresh. A dataset that built nothing (rc 4, no final game listed
yet) is not a failure, but its tree file is the previous run's, so shots and wp_enrich, which
read the pbp, skip it. This runs the processor's own ``run_py`` and wp_enrich step (cut out of
the script) under bash with ``uv`` stubbed.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

SH = Path(__file__).resolve().parents[1] / "scripts" / "daily_mbb_data_processor.sh"
ORDER = ["pbp", "team_box", "player_box", "player_core", "schedules", "shots",
         "player_season_stats", "team_season_stats", "standings", "game_rosters", "rosters", "officials"]  # fmt: skip
BASH = shutil.which("bash")


def _cut(text: str, start: str) -> str:
    """The block from the line starting ``start`` to its closing line at the same indent."""
    lines = text.splitlines()
    i = next(n for n, line in enumerate(lines) if line.strip().startswith(start))
    indent = lines[i][: len(lines[i]) - len(lines[i].lstrip())]
    close = indent + ("fi" if start.endswith("then") else {"(": ")", "{": "}"}[start[-1]])
    j = next(n for n in range(i + 1, len(lines)) if lines[n] == close)
    return "\n".join(line[len(indent) :] for line in lines[i : j + 1])


def _run(tmp_path: Path, fail: str, rc: int = 1, wp: bool = False) -> dict[str, str]:
    sh = SH.read_text(encoding="utf-8")
    script = "\n".join([
        "set -u",
        _cut(sh, "declare -A BUILD_DEPENDS_ON=("),
        "i=2027; RAW_ROOT=raw; SEASON_RC=0; WP_INPUT_RC=0; declare -A DS_FAILED=(); declare -A DS_EMPTY=()",
        # uv run python -m <pkg> --dataset <ds> ...: record the build, exit $RC for the chosen one;
        # uv run python -m <lg>_model_03_wp_enrich ...: record "wp_enrich"
        'uv() { if [ "$5" != "--dataset" ]; then echo wp_enrich >> "$BUILT"; return 0; fi; '
        'echo "$6" >> "$BUILT"; [ "$6" = "$FAIL" ] && return "$RC"; return 0; }',
        _cut(sh, "run_py() {"),
        f"for ds in {' '.join(ORDER)}; do run_py \"$ds\"; done",
        _cut(sh, 'if [ "${WP_INPUT_RC:-0}" != "0" ]; then') if wp else ":",
        'echo "SEASON_RC=$SEASON_RC"; echo "WP_INPUT_RC=$WP_INPUT_RC"; echo "FAILED=${!DS_FAILED[*]}"; '
        'echo "EMPTY=${!DS_EMPTY[*]}"',
    ])  # fmt: skip
    (tmp_path / "python").mkdir()
    (tmp_path / "built.txt").write_text("")
    proc = subprocess.run(
        [BASH, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={"FAIL": fail, "RC": str(rc), "BUILT": str(tmp_path / "built.txt"), "PATH": ""},
    )
    assert proc.returncode == 0, proc.stderr
    out = dict(re.findall(r"^(\w+)=(.*)$", proc.stdout, flags=re.M))
    out["built"] = (tmp_path / "built.txt").read_text().split()
    out["stdout"] = proc.stdout
    return out


pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


def test_nothing_fails_everything_builds(tmp_path):
    r = _run(tmp_path, "")
    assert r["built"] == ORDER
    assert r["SEASON_RC"] == "0" and r["WP_INPUT_RC"] == "0" and r["FAILED"] == ""


def test_a_failed_pbp_skips_every_dataset_that_reads_it(tmp_path):
    r = _run(tmp_path, "pbp")
    skipped = {"team_box", "player_box", "player_core", "schedules", "shots", "player_season_stats"}
    assert r["built"] == [d for d in ORDER if d not in skipped]
    assert set(r["FAILED"].split()) == skipped | {"pbp"}
    assert r["SEASON_RC"] != "0" and r["WP_INPUT_RC"] != "0"
    assert "team_box for season 2027 skipped: pbp failed this run" in r["stdout"]


def test_a_failed_player_box_skips_only_its_readers(tmp_path):
    r = _run(tmp_path, "player_box")
    skipped = {"player_core", "schedules", "player_season_stats"}
    assert r["built"] == [d for d in ORDER if d not in skipped]
    assert set(r["FAILED"].split()) == skipped | {"player_box"}
    # schedules is a wp_enrich input: skipping it must hold wp_enrich back too
    assert r["WP_INPUT_RC"] != "0"


def test_nothing_failing_runs_wp_enrich(tmp_path):
    r = _run(tmp_path, "", wp=True)
    assert r["built"] == [*ORDER, "wp_enrich"]


# datasets that read each one, directly (BUILD_DEPENDS_ON)
READERS = {
    "pbp": {"team_box", "player_box", "shots", "schedules"},
    "team_box": {"schedules"},
    "player_box": {"schedules", "player_core", "player_season_stats"},
    "schedules": set(),
}


@pytest.mark.parametrize("empty", sorted(READERS))
def test_a_dataset_that_built_nothing_skips_its_readers_and_wp_enrich_without_failing(
    tmp_path, empty
):
    """rc 4 is handled like a failure for every dependent and for wp_enrich, but is not one."""
    r = _run(tmp_path, empty, rc=4, wp=True)
    # transitive: a skipped reader is itself "built nothing" for ITS readers
    skipped, todo = set(), set(READERS[empty])
    while todo:
        d = todo.pop()
        skipped.add(d)
        todo |= READERS.get(d, set()) - skipped
    if empty == "player_box":
        skipped |= {"player_core", "player_season_stats"}
    assert r["built"] == [d for d in ORDER if d not in skipped]
    assert set(r["EMPTY"].split()) == skipped | {empty}
    assert r["SEASON_RC"] == "0" and r["WP_INPUT_RC"] == "0" and r["FAILED"] == ""
    assert "skipping wp_enrich" in r["stdout"] and "wp_enrich" not in r["built"]


def test_a_dataset_outside_the_wp_inputs_built_nothing_still_runs_wp_enrich(tmp_path):
    r = _run(tmp_path, "standings", rc=4, wp=True)
    assert "wp_enrich" in r["built"]
    assert r["SEASON_RC"] == "0" and set(r["EMPTY"].split()) == {"standings"}


def test_a_failed_pbp_still_fails_and_holds_wp_enrich_back(tmp_path):
    r = _run(tmp_path, "pbp", wp=True)
    assert "wp_enrich" not in r["built"]
    assert r["SEASON_RC"] != "0"
