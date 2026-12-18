"""CLI entry point: python -m scooter_pipeline [input.csv] [output.json]."""

import sys
from pathlib import Path

from .pipeline import run

DEFAULT_INPUT = Path("data/trips.csv")
DEFAULT_OUTPUT = Path("output/summary.json")


def main(argv=None) -> int:
    args = sys.argv[1:] if argv is None else argv
    input_csv = Path(args[0]) if len(args) > 0 else DEFAULT_INPUT
    output_json = Path(args[1]) if len(args) > 1 else DEFAULT_OUTPUT

    if not input_csv.exists():
        print(f"input file not found: {input_csv}", file=sys.stderr)
        return 1

    summary = run(input_csv, output_json)
    print(f"processed {summary['total_trips']} trips -> {output_json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
