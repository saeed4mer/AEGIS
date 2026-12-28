"""Run verification against the local real-snapshot demonstration scenarios."""

import argparse
import json

from .demo import SCENARIOS, warehouse
from .planner import verify
from .reporting import Verdict


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=[*SCENARIOS, "all"])
    parser.add_argument("--format", choices=["summary", "json"], default="summary")
    parser.add_argument("--max-candidates", type=int, help="limit common-version evaluations per scenario")
    args = parser.parse_args(argv)
    if args.max_candidates is not None and args.max_candidates < 0:
        parser.error("--max-candidates must be non-negative")

    names = list(SCENARIOS) if args.scenario == "all" else [args.scenario]
    with warehouse(cache_size=21 if args.scenario == "all" else 0) as demo:
        reports = [
            verify(name, demo.reader, demo.available(SCENARIOS[name]),
                   {} if name == "missing-evidence" else demo.evidence,
                   max_candidates=args.max_candidates)
            for name in names
        ]
    if args.format == "json":
        data = [report.to_dict() for report in reports] if args.scenario == "all" else reports[0].to_dict()
        print(json.dumps(data, indent=2, allow_nan=False))
    else:
        print("\n\n".join(report.summary() for report in reports))

    if any(report.verdict == Verdict.SEARCH_INCOMPLETE for report in reports):
        return 3
    return 0 if all(report.verdict == Verdict.VERIFIED for report in reports) else 2


if __name__ == "__main__":
    raise SystemExit(main())
