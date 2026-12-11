#!/usr/bin/env python3
"""Compares Temporal's suites on upstream and on tenure membership, per test.

Reads the artifacts of the Tenure suites workflow: directories named
<suite>--<variant>--<run>--<part>, each holding the `go test -json` output in test.json.
A test regresses when it passes in at least two of the three upstream runs and fails in at
least two of the three runs of a fork variant (hmdsefi/tenure#152, TMP-700).

Writes a Markdown report to stdout and every test's result per run to a TSV file, and exits 1
when any regression is found or a run is missing.

Usage: compare.py <artifacts dir> <results.tsv>
"""

import collections
import json
import os
import sys

SUITES = {"functional": ["tenure-gossip", "tenure-gossip-ringcompat"], "integration": ["tenure-gossip"]}
RUNS = ["1", "2", "3"]


def read_results(path):
    """Returns {test: "pass"|"fail"} from a go test -json file; skips are left out.

    A package that fails without a test (a build failure or a timeout panic) counts as the
    test "<package> (package)".
    """
    results = {}
    if not os.path.exists(path):
        return None
    with open(path, errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            action = ev.get("Action")
            if action not in ("pass", "fail"):
                continue
            pkg = ev.get("Package", "")
            test = ev.get("Test")
            if test:
                key = pkg + "." + test
            elif action == "fail":
                key = pkg + " (package)"
            else:
                continue
            # Across a run's parts a test runs in one shard and is skipped in the others; a
            # failure anywhere wins.
            if results.get(key) != "fail":
                results[key] = action
    return results


def main():
    root, tsv = sys.argv[1], sys.argv[2]
    # runs[suite][variant][run] = {test: result}
    runs = collections.defaultdict(lambda: collections.defaultdict(dict))
    missing = []
    parts = collections.defaultdict(set)
    for name in sorted(os.listdir(root)):
        fields = name.split("--")
        if len(fields) != 4:
            continue
        suite, variant, run, part = fields
        res = read_results(os.path.join(root, name, "test.json"))
        if res is None:
            missing.append(name)
            continue
        merged = runs[suite][variant].setdefault(run, {})
        for k, v in res.items():
            if merged.get(k) != "fail":
                merged[k] = v
        parts[(suite, variant, run)].add(part)

    out = []
    w = out.append
    w("# Regression comparison (hmdsefi/tenure#152)\n")
    w("A regression is a test that passes in at least 2 of 3 upstream runs and fails in at least 2 of 3 fork runs.\n")
    if missing:
        w("**Missing results:** " + ", ".join(missing) + "\n")
    regressions_total = 0
    rows = []
    for suite, variants in SUITES.items():
        upstream = runs[suite].get("upstream", {})
        for variant in ["upstream"] + variants:
            for run in RUNS:
                if run not in runs[suite].get(variant, {}):
                    missing.append(f"{suite}/{variant}/run {run}")
        w(f"## {suite}\n")
        w("| variant | run | parts | tests | passed | failed |")
        w("|---|---|---|---|---|---|")
        for variant in ["upstream"] + variants:
            for run in RUNS:
                res = runs[suite].get(variant, {}).get(run, {})
                npass = sum(1 for v in res.values() if v == "pass")
                nfail = sum(1 for v in res.values() if v == "fail")
                w(f"| {variant} | {run} | {len(parts[(suite, variant, run)])} | {len(res)} | {npass} | {nfail} |")
        w("")
        tests = set()
        for v in runs[suite].values():
            for r in v.values():
                tests.update(r)
        for variant in variants:
            fork = runs[suite].get(variant, {})
            regressions = []
            for t in sorted(tests):
                up = [upstream.get(r, {}).get(t, "-") for r in RUNS]
                fk = [fork.get(r, {}).get(t, "-") for r in RUNS]
                rows.append((suite, variant, t, up, fk))
                if up.count("pass") >= 2 and fk.count("fail") >= 2:
                    regressions.append((t, up, fk))
            regressions_total += len(regressions)
            w(f"### {suite}, {variant}: {len(regressions)} regressions\n")
            for t, up, fk in regressions:
                w(f"- `{t}`: upstream {'/'.join(up)}, fork {'/'.join(fk)}")
            flaky = [(t, up, fk) for (s, v, t, up, fk) in rows
                     if s == suite and v == variant and "fail" in fk and (t, up, fk) not in regressions]
            if flaky:
                w(f"\nFailing in some fork run but not a regression ({len(flaky)}):\n")
                for t, up, fk in flaky[:200]:
                    w(f"- `{t}`: upstream {'/'.join(up)}, fork {'/'.join(fk)}")
            w("")
    with open(tsv, "w") as f:
        f.write("suite\tvariant\ttest\tupstream_1\tupstream_2\tupstream_3\tfork_1\tfork_2\tfork_3\n")
        for suite, variant, t, up, fk in rows:
            f.write("\t".join([suite, variant, t] + up + fk) + "\n")
    w(f"**Regressions: {regressions_total}.**")
    if missing:
        w("**Incomplete: " + ", ".join(sorted(set(missing))) + "**")
    print("\n".join(out))
    return 1 if regressions_total or missing else 0


if __name__ == "__main__":
    sys.exit(main())
