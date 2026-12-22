"""Stage 17 -- rolling_windows.

Rolling shooting form (last 50 / 200 attempts per player), from the built ``shots`` and
``schedules`` parquets, this season and every one back to 2006.

No R stage builds it: the calculation lives in sportsdataverse-py.
Numbered after the R range so the shared 01-13 numbers keep meaning
the same dataset in both languages (never compact a hole).

Thin shim over the tested build package: the pipeline logic lives in
``mbb_data_build``; this file exists so the stage sequence is readable from a
directory listing.

Equivalent to::

    python -m mbb_data_build --dataset rolling_windows -s <start> -e <end>
"""

from __future__ import annotations

import sys

from mbb_data_build.cli import main

DATASET = "rolling_windows"

if __name__ == "__main__":
    # DATASET is appended, not prepended: argparse takes the last value for a
    # single-value option, so a stray --dataset on the command line cannot make
    # stage 17 build something other than rolling_windows.
    sys.exit(main([*sys.argv[1:], "--dataset", DATASET]))
