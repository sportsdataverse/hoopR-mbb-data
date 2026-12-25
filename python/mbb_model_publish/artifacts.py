"""Release-asset uploads via the gh CLI (pattern path, copied from the family template)."""

from __future__ import annotations

import subprocess
from pathlib import Path

from sportsdataverse.release import upload_release_sidecars

GH_TIMEOUT_SECONDS = 300

# Release-notes body used when auto-creating a missing release. Keyed by tag;
# falls back to a generic note for any other tag.
_RELEASE_BODY = {
    "mbb_ratings": (
        "Men's college basketball opponent-adjusted team ratings, one row per "
        "team per season: AdjO/AdjD/AdjEM/AdjTempo with dense ranks and an "
        "AdjEM z-score. Built by sdv-py `mbb_team_ratings()` over the released "
        "ESPN schedule + team boxscores."
    ),
    "mbb_player_value": (
        "Men's college basketball per-player-season box Plus/Minus "
        "(offense/defense/total, team-constrained so minutes-weighted player "
        "scores sum to the team's adjusted efficiency margin). Built by sdv-py "
        "`mbb_box_bpm()` over the released ESPN player boxscores."
    ),
    "mbb_team_adjustment_ledger": (
        "How each game adds up to a men's college basketball team's season "
        "AdjEM, one row per team per game, 2005 on: the opponent-adjusted "
        "offense, defense and margin, the game's share of the season rating "
        "(`contribution_em`) and how far the game moved it (`loo_influence`). "
        "Built by sdv-py `mbb_adjustment_ledger()` over the released ESPN "
        "schedule + team boxscores."
    ),
}


#: Release sidecar metadata: the loader a consumer reads each tag through.
#: R's sportsdataverse_save() writes this as package_function.txt/.json beside
#: every published asset; this publisher dropped it along with the timestamp
#: pair. Model tags with no loader fall back to naming this producer -- the
#: convention the ncaa_*_rapm tags already carry on their published sidecars.
PKG_FUNCTION: dict[str, str] = {
    "mbb_player_value": "sportsdataverse.mbb.load_mbb_player_value()",
    "mbb_ratings": "sportsdataverse.mbb.load_mbb_ratings()",
    "mbb_team_adjustment_ledger": "sportsdataverse.mbb.load_mbb_team_adjustment_ledger()",
}
_PRODUCER = "python/mbb_model_publish/artifacts.py"


def _gh_runner(args: list) -> None:
    subprocess.run(["gh", *args], check=True, timeout=GH_TIMEOUT_SECONDS)


def _gh_release_exists(tag: str, repo: str) -> bool:
    """True if a GitHub release for ``tag`` already exists on ``repo``.

    Asks REST, not ``gh release view``, which can say "release not found" of a release that exists
    when the request limit is spent. Only a 404 means missing; anything else raises.
    """
    r = subprocess.run(
        ["gh", "api", f"repos/{repo}/releases/tags/{tag}", "--silent"],
        capture_output=True,
        text=True,
        timeout=GH_TIMEOUT_SECONDS,
    )
    if r.returncode == 0:
        return True
    if "HTTP 404" in r.stderr:
        return False
    raise RuntimeError(f"could not check release {tag} on {repo}: {r.stderr.strip()}")


def fetch_release_card(tag: str, repo: str, name: str, *, get=None) -> dict | None:
    """Download the published ``name`` card from the ``tag`` release; ``None`` if absent.

    Only a 404 (no release yet, or no such asset) means "start a fresh card".
    Every other failure raises: falling back to a fresh card would overwrite
    the published per-season record with this run's seasons only. ``get`` is
    injectable for hermetic testing.
    """
    if get is None:
        import requests

        get = requests.get
    resp = get(f"https://github.com/{repo}/releases/download/{tag}/{name}", timeout=60)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.json()


def upload_artifacts(
    artifacts_dir,
    tag: str,
    repo: str,
    *,
    pattern: str,
    seasons: list[int] | None = None,
    dry_run: bool = False,
    runner=None,
    exists_check=None,
) -> dict:
    """Upload ``artifacts_dir.glob(pattern)`` (sorted) to the ``tag`` release.

    The release is created if it does not already exist (``gh release upload``
    does not create one), so a single call is self-sufficient. Uploads are one
    ``gh release upload`` per file with ``--clobber`` -- never a multi-file
    glob, which silently drops large assets. ``seasons`` names the seasons this
    run built: a ``*_{season}.parquet`` of any other season is a leftover in a
    reused directory and is never uploaded. ``runner`` and ``exists_check``
    are injectable for hermetic testing.
    """
    run = runner or _gh_runner
    exists = exists_check or _gh_release_exists
    files = sorted(Path(artifacts_dir).glob(pattern))
    if seasons is not None:
        built = {str(s) for s in seasons}
        leftovers = [f for f in files if f.suffix == ".parquet" and f.stem[-4:] not in built]
        for f in leftovers:
            print(f"not built by this run, not uploaded: {f}")
        files = [f for f in files if f not in leftovers]
    created_release = False
    if dry_run:
        print(f"[dry-run] would ensure release {repo}:{tag} exists")
    elif not exists(tag, repo):
        body = _RELEASE_BODY.get(tag, f"{tag} (auto-created by mbb_model_publish).")
        run(["release", "create", tag, "--repo", repo, "--title", tag, "--notes", body])
        created_release = True
    uploaded = 0
    for f in files:
        if dry_run:
            print(f"[dry-run] would upload {f} -> {repo}:{tag}")
            continue
        run(["release", "upload", tag, str(f), "--repo", repo, "--clobber"])
        uploaded += 1
    # stamp LAST so the timestamp describes a finished upload, and only when
    # something actually uploaded -- a stamp on a no-op run would claim data
    # moved when it did not
    if uploaded:
        upload_release_sidecars(
            tag, runner=run, pkg_function=PKG_FUNCTION.get(tag, _PRODUCER), repo=repo
        )
    return {
        "uploaded": uploaded,
        "files": [str(f) for f in files],
        "tag": tag,
        "created_release": created_release,
    }
