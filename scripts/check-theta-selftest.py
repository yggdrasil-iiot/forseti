"""Checks the CI self-test of control theta's retry (owner decision of 2026-12-17, plan D9).

usage: python -I scripts/check-theta-selftest.py <report.json> <run>

The self-test runs control theta on one restart shard with -Dforseti.selftest.thetaRefusal=<run>, which makes the stage-2 job of that
run's first attempt refuse at its first cut. Passes (exit 0) only when the report's theta findings show that run retried: exactly one
invalid attempt, attempt 1, whose reason is the theta refusal and names the self-test; the run's valid attempt is 2; the run did not
fail; and it still has a duplicate, loss or revision-gap finding. check-control-report.py checks the control verdict itself. Prints one
line either way.
"""
import json
import sys

THETA_REFUSAL = "theta: stage 2 refused disagreeing evidence topics before the gate observed the run"
SELFTEST = "self-test refusal (selftestRefusal)"


def main(path, run):
    try:
        with open(path, encoding="utf-8") as f:
            r = json.load(f)
    except (OSError, ValueError) as e:
        print(f"theta self-test {run}: no readable report ({e})")
        return 1
    entries = [x for x in (r.get("control") or {}).get("thetaFindings") or [] if x.get("run") == run]
    if len(entries) != 1:
        print(f"theta self-test {run}: {len(entries)} theta findings entries for the run, 1 expected")
        return 1
    x = entries[0]
    problems = []
    invalid = x.get("invalidAttempts") or []
    if len(invalid) != 1:
        problems.append(f"{len(invalid)} invalid attempts, 1 expected")
    else:
        reason = invalid[0].get("reason") or ""
        if invalid[0].get("attempt") != 1:
            problems.append(f"invalid attempt {invalid[0].get('attempt')}, 1 expected")
        if not reason.startswith(THETA_REFUSAL) or SELFTEST not in reason:
            problems.append(f"invalid attempt reason {reason!r}")
    if x.get("attempt") != 2:
        problems.append(f"valid attempt {x.get('attempt')}, 2 expected")
    if "failure" in x:
        problems.append(f"failure {x['failure']!r}")
    if not x.get("findings"):
        problems.append("no duplicate, loss or revision-gap finding")
    if problems:
        print(f"theta self-test {run}: FAIL: " + "; ".join(problems))
        return 1
    print(f"theta self-test {run}: PASS: attempt 1 refused by the self-test and recorded invalid, attempt 2 valid, findings {x['findings']}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1], sys.argv[2]))
