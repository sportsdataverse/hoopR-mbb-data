#!/bin/bash
# Compile hoopR-mbb-data datasets, per season (Python-first cutover).
#
# The 12 raw-derived datasets are built by `mbb_data_build` (parity-validated
# port of espn_mbb_01..10). Build order matters: shots project the built pbp
# parquet; schedules stamp flags from the built pbp/team_box/player_box
# parquets; player_season_stats reads the built player_box for identity.
# All three crosswalks (mbb_11-13) now build in Python too. `.rds` is written
# natively by io.write_dataset in the same pass as the parquet, so there is no
# separate serialize step. The pbp release asset is published by the WP
# enrichment step (after schedules + team_box exist), never by the pbp build.
#
# Usage: bash scripts/daily_mbb_data_processor.sh -s 2026 -e 2026 [-l python|R|derived]
#
# -l derived builds and publishes ONLY rolling_windows, metric_curves and percentiles for
# the season range, from the committed tree.
set -uo pipefail

# -l selects the language for the raw-derived datasets. Python is the
# production default; `-l R` is the rollback path that used to live in a
# separate daily_mbb_R_processor.sh. One script, so the two paths cannot drift
# in season handling, logging or the load-bearing commit format.
# The R path does not compute the second-chance columns (pbp possession_number ..
# sc_play_pts, team_box sc_* / opp_sc_*, player_box sc_*; added in Python for
# ACC-2026-0080), so a `-l R` run ships those datasets without them.
while getopts s:e:l: flag; do
  case "${flag}" in
    s) START_YEAR=${OPTARG};;
    e) END_YEAR=${OPTARG};;
    l) LANG_MODE=${OPTARG};;
    *) echo "usage: $0 -s <start> [-e <end>] [-l python|R|derived]" >&2; exit 2;;
  esac
done
START_YEAR=${START_YEAR:-}
END_YEAR=${END_YEAR:-$START_YEAR}
LANG_MODE=${LANG_MODE:-python}
if [ -z "$START_YEAR" ]; then
  echo "usage: $0 -s <start_year> [-e <end_year>] [-l python|R|derived]" >&2
  exit 1
fi
case "$LANG_MODE" in
  python|R) ;;
  # Only the derived datasets, from the committed tree: a backfill of past seasons. It
  # publishes, whatever SDV_PUBLISH_DERIVED says -- somebody asked for it by name.
  derived) SDV_PUBLISH_DERIVED=1;;
  *) echo "::error ::unknown -l '$LANG_MODE' (expected python, R or derived)" >&2; exit 2;;
esac

# CI has no local hoopR-mbb-raw checkout -- read raw over HTTP (the reason the
# python builders are dual-mode Path|str). Override with HOOPR_MBB_RAW_ROOT.
RAW_ROOT="${HOOPR_MBB_RAW_ROOT:-https://raw.githubusercontent.com/sportsdataverse/hoopR-mbb-raw/main}"

# Scrape-log conventions: unbuffered + utf-8 so mbb_data_build's timestamped
# log lines land in the Actions console AND the tee'd season logfile live.
export PYTHONUNBUFFERED=1
export PYTHONIOENCODING=utf-8

# Dependency order: pbp/team_box/player_box first (schedules reads their
# game-id sets; shots read the pbp parquet), then the rest. rosters come after game_rosters:
# a season whose team pages were captured later is built from them.
PY_DATASETS=(
    pbp
    team_box
    player_box
    player_core
    schedules
    shots
    player_season_stats
    team_season_stats
    standings
    game_rosters
    rosters
    officials
)
# What each python dataset reads out of THIS run's tree (see run_py's skip).
# rosters is left out on purpose: in season it reads only the captured team pages, and a
# failed game_rosters, player_core or player_box must not cost the day's rosters. A past
# season reads those three, so after a failure there, rerun it before using its rosters.
declare -A BUILD_DEPENDS_ON=(
    [team_box]="pbp"
    [player_box]="pbp"
    [shots]="pbp"
    [schedules]="pbp team_box player_box"
    [player_core]="player_box"
    [player_season_stats]="player_box"
)
# The `-l R` rollback path. R has no counterpart for player_core, schedules or
# shots (espn_mbb_01 writes the schedules + shots subsets inline) -- hence the
# gaps, which are deliberate.
R_DATASETS=(
    R/espn_mbb_01_pbp_creation.R
    R/espn_mbb_02_team_box_creation.R
    R/espn_mbb_03_player_box_creation.R
    R/espn_mbb_04_rosters_creation.R
    R/espn_mbb_05_player_season_stats_creation.R
    R/espn_mbb_06_team_season_stats_creation.R
    R/espn_mbb_07_standings_creation.R
    R/espn_mbb_09_game_rosters_creation.R
    R/espn_mbb_10_officials_creation.R
)
# Crosswalks (stages 11-13). FULL flip: all three build in Python. 11 (team)
# was the last holdout -- it was held back on the belief that its KenPom join
# needed the PAID feed, but the join needs KenPom's public team DIRECTORY, not
# ratings, and sdv-py bundles that directory as package data.
#
# `-l R` is the D20 rollback path and still runs all three .R scripts
# unchanged; no .R file was deleted.
R_CROSSWALKS=(
    R/mbb_11_team_crosswalk_creation.R
    R/mbb_12_schedule_crosswalk_creation.R
    R/mbb_13_player_crosswalk_creation.R
)
PY_CROSSWALKS=(
    team_crosswalk
    schedule_crosswalk
    player_crosswalk
)
# Derived datasets (ACC-2026-0365) and what each reads out of THIS run's tree. metric_curves
# reads the ncaa_mbb_shots release instead. The daily workflow sets
# SDV_PUBLISH_DERIVED to "1" unless the repo variable of that name is "0".
PY_DERIVED=(
    rolling_windows
    metric_curves
    percentiles
)
declare -A DERIVED_DEPENDS_ON=(
    [rolling_windows]="shots schedules"
    [percentiles]="team_box schedules"
)
# First season of each (mbb_data_build.config.FIRST_SEASON): an older one is not a failure.
declare -A DERIVED_FIRST_SEASON=(
    [rolling_windows]=2006
    [metric_curves]=2019
    [percentiles]=2005
)

mkdir -p logs
ANY_FAILED=0

# Commit + push, surviving a remote that moved while the build was running.
#
# The previous form pulled BEFORE staging, which can only ever abort: the build
# has just rewritten the tracked parquet/csv files, so `git pull` refuses with
# "Your local changes would be overwritten by merge". It then committed anyway,
# pushed into a non-fast-forward rejection, and swallowed all of it -- a GREEN
# job that published nothing. Observed on hoopR-nba-data run 32204419012
# (2026-08-19), and on wehoop-wnba-data runs 32192069433 + 32192069566.
#
# Order matters: stage and commit FIRST so the tree is clean, and only then
# reconcile with origin. `rebase --merge` rather than `pull --rebase` because
# git's default am backend base64-encodes every parquet blob it replays.
sdv_commit_push() {
  local msg="$1"; shift
  # Rotate any tracked *.log over 50 MiB before staging: GitHub's pre-receive hook rejects a
  # push carrying a blob over 100 MiB, and every later push then carries it too (2026-09-30,
  # cfb_player_stats_logfile_2026.log at 105 MB). A no-op where the droplet helper is absent.
  [ -x "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" ] && "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" -- "$@"
  git add -- "$@" >/dev/null 2>&1 || true
  if git diff --cached --quiet; then
    echo "nothing to commit for: $msg"
    return 0
  fi
  git commit -m "$msg" >/dev/null || { echo "::warning ::commit failed: $msg"; return 1; }
  local attempt out
  for attempt in 1 2 3; do
    if out=$(git push origin HEAD 2>&1); then
      echo "pushed: $msg (attempt $attempt)"
      return 0
    fi
    case $out in *GH001*) break ;; esac  # a file over 100 MiB: retrying cannot succeed
    echo "push rejected (attempt $attempt); syncing with origin"
    git fetch --quiet origin main || true
    if ! git rebase --merge origin/main >/dev/null 2>&1; then
      git rebase --abort >/dev/null 2>&1 || true
      echo "::error ::cannot rebase onto origin/main for: $msg"
      git reset -q --keep HEAD~1 || git reset -q HEAD~1  # drop our commit, as below
      return 1
    fi
  done
  # No size guard before the push (owner, NM-0391): a file over GitHub's 100 MiB limit
  # is rejected here (GH001) and fails the run, with GitHub's reason in the annotation. Then
  # drop our commit AND its file changes (--keep leaves unrelated edits alone): the release
  # already has the file, and a rejected blob left in the tree would ride along in this run's
  # later pushes. HEAD~1, never origin/main: after a failed rebase HEAD sits on the old base,
  # and resetting to origin/main would leave files that undo other writers' pushes.
  local reason
  reason=$(printf '%s\n' "$out" | grep -m1 -E 'GH001|exceeds|declined|error:')
  echo "::error ::push still rejected after $attempt attempt(s): $msg${reason:+ -- $reason}"
  printf '%s\n' "$out" | tail -n 5
  git reset -q --keep HEAD~1 || git reset -q HEAD~1
  return 1
}

# The R stages 01 to 03 hand the season's schedule on through the tree, so a failed one can leave it without its
# flags, and the commit below would push it. git cannot put it back alone (the rds copies are ignored), hence a copy.
# keep_schedule fails when the copy is not complete.
keep_schedule() {
  local f
  [ -d "$2" ] || return 1
  for f in mbb/schedules/*/mbb_schedule_"$1".*; do
    if [ -f "$f" ]; then
      mkdir -p "$2/$(dirname "$f")" && cp -p "$f" "$2/$f" || return 1
    fi
  done
}
# The copy sits under .git, on the tree's own disk and never staged, so putting it back is a rename: it needs no free
# space and never leaves half a file.
put_schedule_back() {
  local f
  for f in mbb/schedules/*/mbb_schedule_"$1".*; do
    [ -f "$2/$f" ] || rm -f "$f"
  done
  for f in "$2"/mbb/schedules/*/mbb_schedule_"$1".*; do
    if [ -f "$f" ]; then
      mv -f "$f" "${f#"$2"/}" || return 1
    fi
  done
}

# Seasons whose shots or schedules were not rebuilt in this run (run_py_derived). A file, because
# each season's block runs in a subshell.
STALE_HISTORY=$(mktemp "/tmp/hoopR_mbb_stale_history.XXXXXX")

for i in $(seq "${START_YEAR}" "${END_YEAR}")
do
    LOGFILE="logs/hoopR_mbb_data_logfile_${i}.log"
    TMPLOG=$(mktemp "/tmp/hoopR_mbb_data_logfile_${i}.XXXXXX.log")
    echo "=== Processing MBB data ($LANG_MODE) for season $i ==="
    # Tee inside the block writes to /tmp (untracked) so the `git pull` calls
    # don't trip over their own log output being written to a tracked file.
    # The block records the worst exit code (RSCRIPT_RC) so a failed compile
    # is surfaced to the workflow rather than masked by a successful git push.
    {
        # main only: a bare pull in CI's one-commit checkout fetches every other branch with its history
        # (28 to 30 minutes a run, 2026-12-21)
        git pull origin main >/dev/null
        git config --local user.email "action@github.com"
        git config --local user.name "Github Action"
        SEASON_RC=0
        R_CHAIN_FAILED=0
        # Every input wp_enrich reads out of the tree (pbp, schedules, team_box).
        # A failed build leaves the PREVIOUS run's file in place, so enriching on
        # top of it would publish stale auxiliary data as fresh.
        WP_INPUT_RC=0
        if [ "$LANG_MODE" = "R" ]; then
            if ! SCHEDULE_KEPT=$(mktemp -d "$(git rev-parse --git-dir)/schedule_kept.XXXXXX") || ! keep_schedule "$i" "$SCHEDULE_KEPT"; then
                echo "::warning ::season $i: could not copy the schedule aside, so stages 01 to 03, which change it, do not run"
                SEASON_RC=1; R_CHAIN_FAILED=1; WP_INPUT_RC=1
            fi
        fi
        # Datasets whose build failed this run (rc != 3). A failed build leaves the PREVIOUS
        # tree file in place, so a dataset that reads it (BUILD_DEPENDS_ON) is skipped rather
        # than published from stale input: the boxes' second-chance columns and shots read
        # the pbp, the schedule flags read the pbp/box game ids, player_core and
        # player_season_stats read player_box.
        declare -A DS_FAILED=()
        # Datasets that built nothing this run (rc 4, NOTHING_BUILT_RC: the schedule loaded and lists
        # no game_json game). Not a failure, but their tree file is the previous run's, so every
        # dataset that reads it (BUILD_DEPENDS_ON) and wp_enrich skip, exactly as for a failure.
        declare -A DS_EMPTY=()

        # ::group:: markers collapse each dataset in the Actions UI; in the
        # tee'd season logfile they read as plain section headers.
        run_py() {
            local ds="$1"
            local dep
            for dep in ${BUILD_DEPENDS_ON[$ds]:-}; do
                if [ -n "${DS_FAILED[$dep]:-}" ]; then
                    echo "::error ::mbb_data_build $ds for season $i skipped: $dep failed this run and $ds reads its tree output"
                    DS_FAILED[$ds]=1
                    SEASON_RC=1
                    case "$ds" in schedules|team_box) WP_INPUT_RC=1;; esac
                    return
                fi
            done
            for dep in ${BUILD_DEPENDS_ON[$ds]:-}; do
                if [ -n "${DS_EMPTY[$dep]:-}" ]; then
                    echo "::notice ::mbb_data_build $ds for season $i skipped: $dep built nothing this run, so its tree file is the previous run's"
                    DS_EMPTY[$ds]=1
                    return
                fi
            done
            # pbp is written to the tree here but published ONLY by the WP
            # enrichment step below (its single writer). publish.py refuses an
            # un-enriched pbp asset, so a plain pbp can never reach the release.
            local pub="--publish"
            [ "$ds" = "pbp" ] && pub=""
            echo "::group::mbb_data_build $ds $i"
            # Run inside python/ so the flat mbb_data_build package is importable
            # (it is not pip-installed; found via CWD/pythonpath). --base ../mbb
            # writes into the repo-root mbb/ tree.
            # --allow-empty: a daily run on a date whose schedule lists no games yet
            # (late October) is not a failure. A failed game, or listed games that
            # reshape to nothing, still exits non-zero (mbb_data_build.build).
            # shellcheck disable=SC2086
            ( cd python && uv run python -m mbb_data_build \
                --dataset "$ds" -s "$i" -e "$i" --base ../mbb --raw-root "$RAW_ROOT" --allow-empty $pub ) || {
                rc=$?
                if [ "$rc" -eq 4 ]; then
                    # mbb_data_build.cli.NOTHING_BUILT_RC: no final game listed yet. Not a
                    # failure, but the tree file is the previous run's.
                    echo "::notice ::mbb_data_build $ds for season $i built nothing (no final game listed yet)"
                    DS_EMPTY[$ds]=1
                else
                    echo "::warning ::mbb_data_build $ds for season $i exited with code $rc"
                    SEASON_RC=$rc
                    # rc 3 = built and published, only the release check failed
                    # (mbb_data_build.cli.GAP_RC): the tree file is fresh.
                    if [ "$rc" -ne 3 ]; then DS_FAILED[$ds]=$rc; fi
                    case "$ds" in pbp|schedules|team_box)
                        if [ "$rc" -ne 3 ]; then WP_INPUT_RC=$rc; fi;;
                    esac
                fi
            }
            echo "::endgroup::"
        }
        run_r() {
            local script="$1"
            # 01, 02 and 03 pass the season's schedule on through the tree, each adding its flag, and 03
            # publishes it: after a failed 01 or 02 it would go out without that flag.
            case "$script" in
                *_01_pbp*|*_02_team_box*|*_03_player_box*)
                    if [ "$R_CHAIN_FAILED" = "1" ]; then
                        echo "::warning ::skipping $script for season $i: the season's schedule was not kept, or an earlier stage that passes it on failed"
                        return 0
                    fi
                    ;;
            esac
            local started
            started=$(mktemp)
            echo "::group::$script $i"
            Rscript "$script" -s "$i" -e "$i" || {
                rc=$?
                echo "::warning ::$script for season $i exited with code $rc"
                SEASON_RC=$rc
                case "$script" in
                    *_01_pbp*|*_02_team_box*|*_03_player_box*)
                        R_CHAIN_FAILED=1
                        # 03 writes the season's schedule after publishing it and before the all-season files. If it
                        # got that far the schedule is complete; otherwise put the previous one back.
                        if [[ "$script" != *_03_player_box* ]] \
                            || [ -z "$started" ] \
                            || [ ! "mbb/schedules/parquet/mbb_schedule_$i.parquet" -nt "$started" ]; then
                            put_schedule_back "$i" "$SCHEDULE_KEPT" \
                              || echo "::error ::season $i: its earlier schedule could not be put back; check mbb/schedules before the next run"
                            WP_INPUT_RC=$rc  # wp_enrich would read the previous run's schedule
                        fi
                        ;;
                esac
            }
            rm -f "$started"
            echo "::endgroup::"
        }

        # Crosswalks build from LIVE ESPN+Torvik+Fox(+KenPom) sources and are
        # known-fragile (segfaults/timeouts on external flakiness). Best-effort
        # in BOTH languages: a crosswalk failure warns but does NOT fail the run
        # -- the core datasets are the daily deliverable and publish
        # independently above. Hence these do NOT reuse run_r/run_py, which set
        # SEASON_RC.
        run_r_crosswalk() {
            local script="$1"
            echo "::group::$script $i"
            Rscript "$script" -s "$i" -e "$i" || echo "::warning ::$script for season $i exited with code $? (crosswalk; non-fatal, live external source)"
            echo "::endgroup::"
        }
        run_py_crosswalk() {
            local ds="$1"
            echo "::group::mbb_data_build $ds $i"
            ( cd python && uv run python -m mbb_data_build \
                --dataset "$ds" -s "$i" -e "$i" --base ../mbb --raw-root "$RAW_ROOT" --publish ) \
                || echo "::warning ::mbb_data_build $ds for season $i exited with code $? (crosswalk; non-fatal, live external source)"
            echo "::endgroup::"
        }

        # Derived datasets read the finished tree, so nothing depends on them. In the daily run a
        # failure warns and never fails the run (the core datasets are the deliverable); a backfill
        # asked for exactly these, so there it does.
        run_py_derived() {
            local ds="$1"
            local dep
            if [ "$i" -lt "${DERIVED_FIRST_SEASON[$ds]}" ]; then
                echo "::notice ::mbb_data_build $ds starts in ${DERIVED_FIRST_SEASON[$ds]}; season $i skipped"
                return
            fi
            # rolling_windows also reads every earlier season, so one that was not rebuilt stops the later ones.
            if [ "$ds" = "rolling_windows" ] && [ -s "$STALE_HISTORY" ]; then
                echo "::notice ::mbb_data_build $ds for season $i skipped: an earlier season's shots or schedules were not rebuilt this run"
                return
            fi
            for dep in ${DERIVED_DEPENDS_ON[$ds]:-}; do
                if [ -n "${DS_FAILED[$dep]:-}${DS_EMPTY[$dep]:-}" ]; then
                    if [ "$ds" = "rolling_windows" ]; then echo "$i" >> "$STALE_HISTORY"; fi
                    echo "::notice ::mbb_data_build $ds for season $i skipped: $dep was not rebuilt this run and $ds reads its tree output"
                    return
                fi
            done
            echo "::group::mbb_data_build $ds $i"
            # --allow-gaps in a backfill only, which publishes season by season. The daily run checks
            # that the release has every season, so a hole a backfill left behind is reported.
            local gaps=""
            if [ "$LANG_MODE" = "derived" ]; then gaps="--allow-gaps"; fi
            # shellcheck disable=SC2086
            ( cd python && uv run python -m mbb_data_build \
                --dataset "$ds" -s "$i" -e "$i" --base ../mbb --raw-root "$RAW_ROOT" $gaps --publish ) || {
                rc=$?
                echo "::warning ::mbb_data_build $ds for season $i exited with code $rc (derived dataset; non-fatal in the daily run)"
                if [ "$LANG_MODE" = "derived" ]; then SEASON_RC=$rc; fi
            }
            echo "::endgroup::"
        }

        if [ "$LANG_MODE" = "derived" ]; then
            echo "derived datasets only: every other dataset keeps its committed tree file"
        elif [ "$LANG_MODE" = "R" ]; then
            for SCRIPT in "${R_DATASETS[@]}"; do run_r "$SCRIPT"; done
            rm -rf "$SCHEDULE_KEPT"
            for SCRIPT in "${R_CROSSWALKS[@]}"; do run_r_crosswalk "$SCRIPT"; done
        else
            for DS in "${PY_DATASETS[@]}"; do run_py "$DS"; done
            for DS in "${PY_CROSSWALKS[@]}"; do run_py_crosswalk "$DS"; done
        fi

        if [ "$LANG_MODE" != "derived" ]; then
        # Win-probability enrichment -- the ONLY publisher of play_by_play_$i:
        # reads the tree pbp/schedules/team_box built above, appends
        # pregame_home_prob + home_win_prob, rewrites parquet/csv/rds and uploads.
        # MUST run after the dataset loop (it needs schedules + team_box) and is
        # FATAL: a pbp that is not enriched is a pbp that is not published (the
        # release keeps the previous enriched asset; the tree still commits the
        # plain build). The old publish-plain-then-re-enrich order stripped the
        # WP columns off the release on every nightly + the 2026-08-26 history
        # republish, which broke the platform's win-probability page. In `-l R`
        # mode espn_mbb_01 writes the tree parquet and no longer uploads it, so
        # this step is the single writer there too.
        echo "::group::wp_enrich $i"
        if [ "${WP_INPUT_RC:-0}" != "0" ]; then
            # Never enrich a tree whose inputs failed to rebuild: it holds the
            # previous run's (or a partial) season and would ship as fresh.
            echo "::error ::a wp_enrich input (pbp/schedules/team_box) failed (rc=$WP_INPUT_RC); skipping wp_enrich -- release keeps the previous enriched asset"
        elif [ -n "${DS_EMPTY[pbp]:-}${DS_EMPTY[schedules]:-}${DS_EMPTY[team_box]:-}" ]; then
            # A wp_enrich input is the previous run's tree file: enriching it would republish it as fresh.
            echo "::notice ::a wp_enrich input (pbp/schedules/team_box) built nothing for season $i this run; skipping wp_enrich -- release keeps its current asset"
        else
            ( cd python && uv run python -m mbb_model_03_wp_enrich -s "$i" -e "$i" --base ../mbb ) || {
                rc=$?
                echo "::error ::wp_enrich for season $i exited with code $rc -- pbp NOT published this run"
                SEASON_RC=$rc
            }
        fi
        echo "::endgroup::"
        fi  # LANG_MODE != derived

        # Last, so an optional dataset never holds the core ones back.
        if [ "${SDV_PUBLISH_DERIVED:-}" = "1" ] && [ "$LANG_MODE" != "R" ]; then
            for DS in "${PY_DERIVED[@]}"; do run_py_derived "$DS"; done
        fi

        echo "RSCRIPT_RC=$SEASON_RC" > "/tmp/_rscript_rc_${i}"
        # Grep-able terminal line for the season logfile (scrape-log convention).
        echo "season $i EXIT=$SEASON_RC"
        # Commit whatever datasets succeeded even if one step errored -- the
        # per-dataset error handling keeps partial output usable.
        # Load-bearing subject: downstream tooling parses the years out of it.
        # Owner, 2026-12-13: warn, never fail, once a pbp parquet passes 97 MiB, the
        # point to split the season file before GitHub's 100 MiB limit refuses the push.
        find mbb/pbp -name '*.parquet' -size +97M -exec printf '::warning ::%s is over 97 MiB (GitHub refuses 100 MiB): split the season file\n' {} \; 2>/dev/null || true
        sdv_commit_push "MBB Data Updated (Start: $i End: $i)" mbb . || echo 1 > "/tmp/_push_rc_${i}"
        # A rejected push drops this season's rebuilt shots and schedules from the tree, and later
        # rolling windows read them. A backfill rebuilds neither.
        if [ -s "/tmp/_push_rc_$i" ] && [ "$LANG_MODE" != "derived" ]; then
            echo "$i" >> "$STALE_HISTORY"
        fi
    } 2>&1 | tee "$TMPLOG"
    # A pipeline stage is a subshell: a return code set inside the tee'd block is lost, so
    # the block records a failed tree push in this file and the parent reads it back.
    [ -s "/tmp/_push_rc_${i}" ] && PUSH_RC=1; rm -f "/tmp/_push_rc_${i}"
    RSCRIPT_RC=$(sed 's/RSCRIPT_RC=//' "/tmp/_rscript_rc_${i}" 2>/dev/null)
    rm -f "/tmp/_rscript_rc_${i}"

    # Block is finished and pushed; tee has closed $TMPLOG. Now copy the log
    # into its tracked location and commit/push it on its own.
    cp "$TMPLOG" "$LOGFILE"
    git stash -u --quiet 2>/dev/null || true
    git stash pop --quiet 2>/dev/null || true
    sdv_commit_push "MBB Data log update (Start: $i End: $i)" "$LOGFILE" || PUSH_RC=1
    rm -f "$TMPLOG"

    # Propagate any non-zero exit code so the workflow reports failure.
    # Don't `exit` immediately -- iterate the rest of the requested seasons.
    if [ "${RSCRIPT_RC:-0}" != "0" ]; then
        echo "::error ::At least one creation step for season $i exited with code $RSCRIPT_RC"
        ANY_FAILED=1
    fi
done

# ---- Run summary: updated releases + remaining warnings/errors ----
# Prints a cli summary to the Action log and (when set) writes markdown to
# $GITHUB_STEP_SUMMARY so the run's Summary tab shows what landed and what didn't.
if [ "$LANG_MODE" = "R" ]; then
    Rscript R/run_summary.R -s "$START_YEAR" -e "$END_YEAR" || true
else
    ( cd python && uv run python -m mbb_data_build.summary --logs ../logs -s "$START_YEAR" -e "$END_YEAR" ) || true
fi

if [ "${ANY_FAILED:-0}" != "0" ]; then
    echo "::error ::At least one season's creation step exited non-zero. See per-season logs."
    exit 1
fi

# A rejected push is a FAILED run, not a green one. Release assets upload on a
# separate path and can succeed while the repo mirror is left stale.
if [ "${PUSH_RC:-0}" != "0" ]; then
  echo "::error ::At least one commit failed to reach origin; the repo mirror is stale."
  exit 1
fi
