"""A tree push that GitHub rejects fails the daily run, and the rejected commit is dropped.

There is no producer-side size guard (owner, NM-0391): a parquet over GitHub's
100 MiB limit is committed, the push is rejected (GH001), and that rejection must turn the
run red. It did not: the tree push runs inside the processor's ``{ ... } | tee`` block, a
subshell, so its ``PUSH_RC=1`` was lost. This runs the processor's own ``sdv_commit_push``
and its tree-push and read-back lines (cut out of the script) against a local remote whose
pre-receive hook rejects every push.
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


def _line(text: str, needle: str) -> str:
    (line,) = [ln.strip() for ln in text.splitlines() if needle in ln]
    return line


@pytest.mark.skipif(BASH is None or shutil.which("git") is None, reason="needs bash and git")
def test_rejected_tree_push_fails_the_run_and_drops_the_commit(tmp_path):
    sh = SH.read_text(encoding="utf-8")
    fn = re.search(r"^sdv_commit_push\(\) \{\n.*?^\}$", sh, re.S | re.M).group(0)
    push = _line(sh, 'echo 1 > "/tmp/_push_rc_${i}"')
    readback = _line(sh, '&& PUSH_RC=1; rm -f "/tmp/_push_rc_${i}"')
    script = f"""
set -u
: > gitconfig
export GIT_CONFIG_GLOBAL="$PWD/gitconfig" GIT_CONFIG_NOSYSTEM=1 SDV_ROTATE_LOGS=/nonexistent
git init -q --bare -b main remote.git
git -C remote.git config core.hooksPath hooks
git init -q -b main work && cd work
git config user.email t@t && git config user.name t
mkdir -p {TREE} logs && echo old > {TREE}/f && git add . && git commit -qm init
git remote add origin ../remote.git && git push -q origin main && git fetch -q origin
printf '#!/bin/sh\\necho "error: GH001: Large files detected." >&2\\nexit 1\\n' \\
  > ../remote.git/hooks/pre-receive
chmod +x ../remote.git/hooks/pre-receive
{fn}
i=t$$; PUSH_RC=0
echo new > {TREE}/f
{{
{push}
}} 2>&1 | tee out.log
{readback}
echo "PUSH_RC=$PUSH_RC"
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] && echo HEAD_AT_ORIGIN
echo "WORKTREE=$(cat {TREE}/f)"
rm ../remote.git/hooks/pre-receive
echo log > logs/l.log
sdv_commit_push "log update" logs/l.log >/dev/null; echo "LOG_RC=$?"
echo "REMOTE=$(git -C ../remote.git show main:{TREE}/f)"
"""
    r = subprocess.run(
        [BASH, "-c", script], cwd=tmp_path, capture_output=True, text=True, timeout=300
    )
    out = r.stdout + r.stderr
    assert "PUSH_RC=1" in out, out  # the run fails
    assert "GH001" in out, out  # with GitHub's reason in the log
    assert "HEAD_AT_ORIGIN" in out, out  # the rejected commit is dropped ...
    assert "WORKTREE=new" in out, out  # ... but not the rebuilt file
    assert "LOG_RC=0" in out and "REMOTE=old" in out, out  # later pushes land without it
