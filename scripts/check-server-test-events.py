#!/usr/bin/env python3
"""Require exact package and test run/pass events from a focused Go test run."""
import argparse
from collections import Counter
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("count", type=int)
    parser.add_argument("cases", nargs="+", metavar="PACKAGE:TEST")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("count must be positive")
    expected = {tuple(case.split(":", 1)) for case in args.cases}
    seen = Counter()
    try:
        with args.log.open() as stream:
            for line in stream:
                event = json.loads(line)
                action = event["Action"]
                case = (event.get("Package"), event.get("Test"))
                if action in {"fail", "build-fail"} or (action == "skip" and case in expected):
                    raise ValueError(f"unexpected {action}: {case}")
                if action in {"run", "pass"} and case in expected:
                    seen[(*case, action)] += 1
        invalid = [f"{package}:{test} {action}={seen[package, test, action]}"
                   for package, test in sorted(expected) for action in ("run", "pass")
                   if seen[package, test, action] != args.count]
        if invalid:
            raise ValueError(f"expected {args.count} of each run/pass event: {', '.join(invalid)}")
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"{error}\n")
    print(f"{len(expected)} exact test cases ran and passed ({args.count} repetitions)")


if __name__ == "__main__":
    main()
