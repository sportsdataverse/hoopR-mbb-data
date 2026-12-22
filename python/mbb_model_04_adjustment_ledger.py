"""Stage 04 — MBB opponent-adjustment ledger (each game's share of a team's season AdjEM).

Thin numbered entry over ``mbb_model_publish adjustment-ledger``; args forward verbatim (injects the
``adjustment-ledger`` subcommand).
Compute-on-demand (engines in sdv-py); card sidecar is the per-publish ledger.
Usage::

    python -m mbb_model_04_adjustment_ledger --seasons 2005:2027
    MBB_MODELS_ARGS="--seasons 2005:2027" scripts/mbb_models.sh 04
"""

from __future__ import annotations

import sys


def main(argv: list[str] | None = None) -> int:
    from mbb_model_publish.cli import main as _main

    argv = list(argv) if argv is not None else sys.argv[1:]
    return _main(["adjustment-ledger", *argv])


if __name__ == "__main__":
    raise SystemExit(main())
