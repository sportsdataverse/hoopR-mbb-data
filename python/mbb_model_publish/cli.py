from __future__ import annotations

import argparse

from .artifacts import fetch_release_card, upload_artifacts
from .builders import (
    build_adjustment_ledger,
    build_player_value,
    build_ratings,
    write_adjustment_ledger_card,
    write_player_value_card,
    write_player_value_coefficients,
    write_ratings_card,
)


def _write_player_value_sidecars(results, out_dir, *, existing=None):
    """Card + the fitted coefficient vector, both picked up by the upload pattern."""
    path = write_player_value_card(results, out_dir, existing=existing)
    write_player_value_coefficients(out_dir)
    return path


def _seasons(spec: str) -> list[int]:
    """Parse ``2002:2026`` or ``2025`` into a season list."""
    if ":" in spec:
        start, end = spec.split(":", 1)
        return list(range(int(start), int(end) + 1))
    return [int(spec)]


def _add_common(p: argparse.ArgumentParser, default_out: str, default_tag: str) -> None:
    p.add_argument(
        "--seasons",
        required=True,
        help="a season (2025) or an inclusive range (2002:2026); wehoop end-year convention",
    )
    p.add_argument("--out", default=default_out)
    p.add_argument("--tag", default=default_tag)
    p.add_argument("--repo", default="sportsdataverse/sportsdataverse-data")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument(
        "--build-only",
        action="store_true",
        help="write parquet + card, skip the upload",
    )


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="wbb_model_publish")
    sub = ap.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("ratings", help="build + publish opponent-adjusted team ratings")
    _add_common(r, "out/wbb_ratings", "wbb_ratings")

    v = sub.add_parser("player-value", help="build + publish per-player box Plus/Minus")
    _add_common(v, "out/wbb_player_value", "wbb_player_value")

    a = sub.add_parser(
        "adjustment-ledger", help="build + publish each game's share of a team's season AdjEM"
    )
    _add_common(a, "out/wbb_team_adjustment_ledger", "wbb_team_adjustment_ledger")

    return ap


def _run(args, builder, card_writer, stem: str) -> int:
    # fetch BEFORE the build so a non-404 download failure aborts before any
    # upload; the card is then merged, never overwritten with this run's seasons
    existing = (
        None if args.build_only else fetch_release_card(args.tag, args.repo, f"{stem}_card.json")
    )
    results = builder(_seasons(args.seasons), args.out)
    if not results:
        print(f"{stem}: nothing to publish")
        return 0
    card_writer(results, args.out, existing=existing)
    total = sum(r["rows"] for r in results)
    if args.build_only:
        print(f"{stem}: built seasons={len(results)} rows={total} -> {args.out} (build-only)")
        return 0
    res = upload_artifacts(
        args.out,
        args.tag,
        args.repo,
        pattern=f"{stem}_*.*",
        seasons=[r["season"] for r in results],
        dry_run=args.dry_run,
    )
    created = " (created release)" if res.get("created_release") else ""
    print(
        f"publish: seasons={len(results)} rows={total} uploaded={res['uploaded']} "
        f"-> {args.repo}:{res['tag']}" + created + (" (dry-run)" if args.dry_run else "")
    )
    return 0


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "ratings":
        return _run(args, build_ratings, write_ratings_card, "wbb_ratings")
    if args.cmd == "player-value":
        return _run(args, build_player_value, _write_player_value_sidecars, "wbb_player_value")
    if args.cmd == "adjustment-ledger":
        return _run(
            args,
            build_adjustment_ledger,
            write_adjustment_ledger_card,
            "wbb_team_adjustment_ledger",
        )
    return 0
