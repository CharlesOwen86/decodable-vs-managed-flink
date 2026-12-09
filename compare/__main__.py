"""Run one or both local processing paths. No AWS, no Decodable account."""

from __future__ import annotations

import argparse
import logging
import sys

from compare.flink_path import run as run_flink
from compare.sql_runner import run as run_sql


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Decodable-vs-MSF local paths")
    parser.add_argument(
        "path",
        nargs="?",
        choices=("both", "flink", "sql"),
        default="both",
        help="flink = Python aggregator; sql = Decodable-style SQL runner",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.path in {"both", "flink"}:
        stats = run_flink()
        print(
            "flink_path: "
            f"{stats['accepted']} accepted, {stats['dropped']} dropped, {stats['late']} late "
            f"-> {stats['output_dir']}"
        )
    if args.path in {"both", "sql"}:
        stats = run_sql()
        print(
            "sql_runner: "
            f"engine={stats['engine']} {stats['accepted']} accepted, {stats['dropped']} dropped "
            f"-> {stats['output_dir']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
