"""Stage 18 -- metric_curves.

Field-goal percentage by shot distance (league, team, player), from the
``ncaa_mbb_shots`` release (stats.ncaa.org shot charts, 2019 on), not the tree.

No R stage builds it: the calculation lives in sportsdataverse-py.
Numbered after the R range so the shared 01-13 numbers keep meaning
the same dataset in both languages (never compact a hole).

Thin shim over the tested build package: the pipeline logic lives in
``mbb_data_build``; this file exists so the stage sequence is readable from a
directory listing.

Equivalent to::

    python -m mbb_data_build --dataset metric_curves -s <start> -e <end>
"""

from __future__ import annotations

import sys

from mbb_data_build.cli import main

DATASET = "metric_curves"

if __name__ == "__main__":
    # DATASET is appended, not prepended: argparse takes the last value for a
    # single-value option, so a stray --dataset on the command line cannot make
    # stage 18 build something other than metric_curves.
    sys.exit(main([*sys.argv[1:], "--dataset", DATASET]))
