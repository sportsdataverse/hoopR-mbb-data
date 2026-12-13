"""A tree push that GitHub rejects fails the daily run, and the rejected commit is dropped.

There is no producer-side size guard (owner, NM-0391): a parquet over GitHub's
100 MiB limit is committed, the push is rejected (GH001), and that rejection must turn the
run red. It did not: the tree push runs inside the processor's ``{ ... } | tee`` block, a
subshell, so its ``PUSH_RC=1`` was lost. These run the processor's own ``sdv_commit_push``
and its tree-push and read-back lines (cut out of the script) against local remotes.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

SH = Path(__file__).resolve().parents[1] / "scripts" / "daily_mbb_data_processor.sh"
TREE = "mbb"
BASH = shutil.which("bash")
PUSH_MARK = 'echo 1 > "/tmp/_push_rc_${i}"'
READBACK_MARK = '&& PUSH_RC=1; rm -f "/tmp/_push_rc_${i}"'

pytestmark = pytest.mark.skipif(
    BASH is None or shutil.which("git") is None, reason="needs bash and git"
)


def _line(text: str, needle: str) -> str:
    (line,) = [ln.strip() for ln in text.splitlines() if needle in ln]
    return line


def _run(tmp_path: Path, body: str) -> str:
    sh = SH.read_text(encoding="utf-8")
    fn = re.search(r"^sdv_commit_push\(\) \{\n.*?^\}$", sh, re.S | re.M).group(0)
    script = f"""
set -u
: > gitconfig
export GIT_CONFIG_GLOBAL="$PWD/gitconfig" GIT_CONFIG_NOSYSTEM=1 SDV_ROTATE_LOGS=/nonexistent
git init -q --bare -b main remote.git
git -C remote.git config core.hooksPath hooks
git init -q -b main work && cd work
git config user.email t@t && git config user.name t
mkdir -p {TREE} logs && echo a0 > {TREE}/a && echo b0 > {TREE}/b && git add . && git commit -qm init
git remote add origin ../remote.git && git push -q origin main && git fetch -q origin
{fn}
i=t$$; PUSH_RC=0
{body}
{{
{_line(sh, PUSH_MARK)}
}} 2>&1 | tee ../out.log  # outside the repo, like the processor's /tmp log
{_line(sh, READBACK_MARK)}
echo "PUSH_RC=$PUSH_RC"
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] && echo HEAD_AT_ORIGIN
echo "WORKTREE=$(cat {TREE}/a)"
rm -f ../remote.git/hooks/pre-receive
echo log > logs/l.log
sdv_commit_push "log update" logs/l.log >/dev/null; echo "LOG_RC=$?"
echo c > {TREE}/c  # the next season's tree push stages the whole tree, stale files too
sdv_commit_push "next season" {TREE} >/dev/null; echo "NEXT_RC=$?"
echo "REMOTE_A=$(git -C ../remote.git show main:{TREE}/a)"
echo "REMOTE_B=$(git -C ../remote.git show main:{TREE}/b)"
"""
    r = subprocess.run(
        [BASH, "-c", script], cwd=tmp_path, capture_output=True, text=True, timeout=300
    )
    return r.stdout + r.stderr


def test_the_tree_push_result_is_read_back_outside_the_teed_block():
    # the read-back must run in the parent shell, i.e. after the block's `| tee`
    sh = SH.read_text(encoding="utf-8")
    tee = sh.index('} 2>&1 | tee "$TMPLOG"')
    assert sh.index(PUSH_MARK) < tee < sh.index(READBACK_MARK)


def test_rejected_tree_push_fails_the_run_and_drops_the_commit(tmp_path):
    out = _run(
        tmp_path,
        f"""
printf '#!/bin/sh\\necho "error: GH001: Large files detected." >&2\\nexit 1\\n' \\
  > ../remote.git/hooks/pre-receive
chmod +x ../remote.git/hooks/pre-receive
echo a1 > {TREE}/a
""",
    )
    assert "PUSH_RC=1" in out, out  # the run fails ...
    assert "::error ::push still rejected after 1 attempt(s)" in out, out  # ... at once
    assert "-- remote: error: GH001" in out or "-- error: GH001" in out, out  # with the reason
    assert "HEAD_AT_ORIGIN" in out, out  # the rejected commit is dropped,
    assert "WORKTREE=a0" in out, out  # and its file change: the release already has it
    assert "LOG_RC=0" in out and "NEXT_RC=0" in out, out  # later pushes land
    assert "REMOTE_A=a0" in out, out  # without the rejected change


def test_failed_rebase_does_not_revert_what_another_writer_pushed(tmp_path):
    # another writer pushes a conflicting change to `a` and an unrelated one to `b`
    out = _run(
        tmp_path,
        f"""
git clone -q ../remote.git ../other && (
  cd ../other && git config user.email o@o && git config user.name o &&
  echo a_other > {TREE}/a && echo b_other > {TREE}/b && git commit -qam other && git push -q
)
echo a1 > {TREE}/a
""",
    )
    assert "cannot rebase onto origin/main" in out, out
    assert "PUSH_RC=1" in out, out
    assert "LOG_RC=0" in out and "NEXT_RC=0" in out, out  # later pushes land, rebased
    assert "REMOTE_A=a_other" in out and "REMOTE_B=b_other" in out, out  # nothing reverted


def test_a_pbp_parquet_over_97_mib_warns_without_failing(tmp_path):
    sh = SH.read_text(encoding="utf-8")
    # after the last pbp writer (wp_enrich), before the tree push
    assert sh.index("_model_03_wp_enrich -s") < sh.index("-size +97M") < sh.index(PUSH_MARK)
    line = _line(sh, "-size +97M")
    pbp = tmp_path / TREE / "pbp" / "parquet"
    pbp.mkdir(parents=True)
    for name, size in (("big", 97 * 2**20 + 1), ("at_limit", 97 * 2**20)):
        with open(pbp / f"play_by_play_{name}.parquet", "wb") as f:
            f.truncate(size)
    for cwd in (tmp_path, pbp):  # with and without the tree: a missing dir is not an error
        r = subprocess.run(
            [BASH, "-c", f"set -euo pipefail\n{line}\necho DONE"],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert r.returncode == 0 and "DONE" in r.stdout, r.stdout + r.stderr
    out = subprocess.run([BASH, "-c", line], cwd=tmp_path, capture_output=True, text=True)
    warned = out.stdout.splitlines()
    assert warned == [
        f"::warning ::{TREE}/pbp/parquet/play_by_play_big.parquet is over 97 MiB"
        " (GitHub refuses 100 MiB): split the season file"
    ]
