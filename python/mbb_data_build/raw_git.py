"""Read the raw repository with git when raw.githubusercontent.com refuses.

On 2026-12-26 and 12-27 raw.githubusercontent.com answered HTTP 503 to every one of the 2,757 games of a daily
run, for longer than any sensible retry, while github.com served the same files. ``ingest._http_get_bytes`` turns
here once a read has used up its attempts, and the rest of the process then reads from here directly.

The repository is cloned without file contents (about 12 MB, seconds) into a temporary folder, and git downloads
each file as it is asked for. The contract is the HTTP reader's: ``None`` only when the commit does not hold the
file, :class:`GitReadError` for any failure, so a refused read never looks like an absent one.

The same file lives in hoopR-mbb-data, wehoop-wbb-data, hoopR-nba-data and wehoop-wnba-data. Change all four.
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
import tempfile
import threading
import time

log = logging.getLogger(__name__)

_RAW_URL = re.compile(r"https://raw\.githubusercontent\.com/([\w.-]+)/([\w.-]+)/([\w.-]+)/(.+)")
_ATTEMPTS = 4
_TIMEOUT = 180  # seconds for one git command
_sleep = time.sleep  # tests replace it


class GitReadError(RuntimeError):
    """git could not answer: whether the file exists is unknown."""


def _git(args: list[str], cwd: str | None = None) -> bytes:
    """Run git, up to ``_ATTEMPTS`` times; stdout, or :class:`GitReadError` with the end of git's message."""
    # never prompt: github.com asks for a login when a repository is missing or private
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "never", "LC_ALL": "C"}
    said = ""
    for attempt in range(_ATTEMPTS):
        if attempt:
            _sleep(5.0 * 2 ** (attempt - 1))
        try:
            done = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, timeout=_TIMEOUT)
        except (OSError, subprocess.TimeoutExpired) as e:
            said = f"{type(e).__name__}: {e}"
            continue
        if done.returncode == 0:
            return done.stdout
        said = " / ".join(done.stderr.decode("utf-8", "replace").split("\n")[-3:]).strip(" /") or f"exit {done.returncode}"
    raise GitReadError(f"git {args[0]} failed {_ATTEMPTS} times: {said}")


class _Clone:
    """One repository at one branch, cloned on first use and removed when the process ends."""

    def __init__(self, owner: str, repo: str, ref: str) -> None:
        self.url, self.ref = f"https://github.com/{owner}/{repo}", ref
        self._lock = threading.Lock()
        self._tmp: tempfile.TemporaryDirectory | None = None
        self._error: GitReadError | None = None

    def _dir(self) -> str:
        with self._lock:
            if self._error is not None:  # the other workers need not each wait out the same failure
                raise self._error
            if self._tmp is None:
                tmp = tempfile.TemporaryDirectory(prefix="raw_git_", ignore_cleanup_errors=True)
                try:
                    _git(["init", "--quiet", "--bare", tmp.name])
                    for key, value in (
                        ("remote.origin.url", self.url),
                        ("remote.origin.promisor", "true"),
                        ("remote.origin.partialclonefilter", "blob:none"),
                        ("gc.auto", "0"),  # a pack per file: never stop to repack them
                        ("maintenance.auto", "false"),
                    ):
                        _git(["config", key, value], cwd=tmp.name)
                    _git(
                        ["fetch", "--quiet", "--depth=1", "--filter=blob:none", "origin", f"{self.ref}:refs/heads/raw"],
                        cwd=tmp.name,
                    )
                except GitReadError as e:
                    self._error = e
                    raise
                self._tmp = tmp
                log.warning("raw.githubusercontent.com refuses reads; reading %s with git instead", self.url)
            return self._tmp.name

    def read(self, path: str) -> bytes | None:
        where = self._dir()
        entry = _git(["ls-tree", "refs/heads/raw", "--", path], cwd=where).split()
        if not entry:
            return None  # the commit is complete here, so this is the one sure "absent"
        return _git(["cat-file", "blob", entry[2].decode()], cwd=where)


_clones: dict[tuple[str, str, str], _Clone] = {}
_clones_lock = threading.Lock()
_refused = False


def handles(url: str) -> bool:
    """Whether ``url`` is a raw.githubusercontent.com file, the only kind read here."""
    return _RAW_URL.fullmatch(url) is not None


def refused(url: str) -> bool:
    """Whether raw.githubusercontent.com already refused a file in this process, so ``url`` should not be tried there."""
    return _refused and handles(url)


def read(url: str) -> bytes | None:
    """The file at a raw.githubusercontent.com ``url`` through git; ``None`` only if the branch does not hold it."""
    global _refused
    m = _RAW_URL.fullmatch(url)
    if m is None:
        raise GitReadError(f"not a raw.githubusercontent.com file: {url}")
    owner, repo, ref, path = m.groups()
    _refused = True
    with _clones_lock:
        clone = _clones.setdefault((owner, repo, ref), _Clone(owner, repo, ref))
    return clone.read(path)
