#!/usr/bin/env python3
"""Require exact Go JSON run/pass events for every owning-cell test case."""

import argparse
from collections import Counter
from itertools import product
import json
from pathlib import Path


def inventory(suite):
    manifest = json.loads(Path(__file__).with_name("owning-cell-cases.json").read_text())
    if suite in ("core", "race"):
        cases = manifest["core"]
        if suite == "race":
            cases = {name: parts for name, parts in cases.items() if name.endswith("InFlightLeaseLoss")}
        return {"/".join((name, *leaf)) for name, parts in cases.items() for leaf in product(*parts)}
    modes = manifest["fixture_modes"]
    return {
        "/".join((name, *leaf))
        for category, applicable in (("fixture", modes), ("fixture_http_only", [mode for mode in modes if not mode.startswith("direct/")]))
        for name, parts in manifest[category].items()
        for leaf in product(applicable, *parts)
    }


def check(stream, package, leaves):
    if not leaves:
        raise ValueError("empty required test inventory")
    seen = Counter()
    for line in stream:
        event = json.loads(line)
        action = event["Action"]
        if action in ("skip", "fail", "build-fail"):
            raise ValueError(f"unexpected {action} event: {event}")
        if event.get("Package") == package:
            seen[event.get("Test", ""), action] += 1

    # Mode names such as direct/job are a single t.Run label; Go emits no
    # separate event for the direct prefix. Require top-level tests and leaves.
    required = {("", "start"), ("", "pass")}
    required.update((test, action) for test in leaves | {leaf.split("/", 1)[0] for leaf in leaves} for action in ("run", "pass"))
    invalid = sorted((test, action, seen[test, action]) for test, action in required if seen[test, action] != 1)
    if invalid:
        raise ValueError(f"expected exactly one event per case in {package}; (test, action, actual): {invalid}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("core", "fixture", "race"))
    parser.add_argument("package")
    parser.add_argument("log", type=Path)
    args = parser.parse_args()
    leaves = inventory(args.suite)
    try:
        with args.log.open() as stream:
            check(stream, args.package, leaves)
    except (OSError, ValueError, KeyError) as err:
        parser.exit(1, f"{args.suite}: {err}\n")
    print(f"{args.suite}: {len(leaves)} exact leaves ran and passed in {args.package}")


if __name__ == "__main__":
    main()
