"""Checks the CI self-test of control theta's retry (owner decision of 2026-12-17, plan D9).

usage: python -I scripts/check-theta-selftest.py <report.json> <run>

The self-test runs control theta on one restart shard with -Dforseti.selftest.thetaRefusal=<run>, which makes the stage-2 job of that
run's first attempt refuse at its first cut. Passes (exit 0) only when the report's theta findings show that run retried: attempt 1 is
invalid, and its reason is the theta refusal and names the self-test; every later invalid attempt either missed the kill window, because
a periodic checkpoint completed between the batch and the kill (RestartInjector.killDuringCut), or was refused by stage 2 because the
evidence topics really disagreed (Stage2Stations.requireAgreement), which is what the retry is for; the valid attempt is the next one;
the run did not fail; and it still has a duplicate, loss or revision-gap finding. A later attempt that is invalid for any other reason,
the self-test's own refusal included, fails. check-control-report.py checks the control verdict itself. Prints one line either way.
"""
import json
import re
import sys

THETA_REFUSAL = "theta: stage 2 refused disagreeing evidence topics before the gate observed the run"
SELFTEST = "self-test refusal (selftestRefusal)"
# RestartInjector's reason for a kill that came after the next checkpoint. That checkpoint is periodic, so the self-test cannot rule it out.
MISSED_WINDOW = re.compile(r"theta: a checkpoint completed between batch \d+ and the kill \(before (?:\d+|null), on disk \d+\)")
# Stage2Stations.requireAgreement on a torn publication. Where the kill lands decides whether it happens, so it can hit any attempt.
REAL_REFUSAL = re.compile(re.escape(THETA_REFUSAL) + r", not a finding \(owner decision 2026-12-17\): "
                          r"\S+: the evidence topics disagree on cut \d+/\d+ merged \[[\d, ]*\]/\[[\d, ]*\]")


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
    if not invalid:
        problems.append("no invalid attempt, attempt 1 expected")
    for no, a in enumerate(invalid, 1):
        reason = a.get("reason") or ""
        if a.get("attempt") != no:
            problems.append(f"invalid attempt {a.get('attempt')}, {no} expected")
        if no == 1 and (not reason.startswith(THETA_REFUSAL) or SELFTEST not in reason):
            problems.append(f"invalid attempt 1 reason {reason!r}, the self-test refusal expected")
        if no > 1 and not MISSED_WINDOW.fullmatch(reason) and not REAL_REFUSAL.fullmatch(reason):
            problems.append(f"invalid attempt {no} reason {reason!r}, only a missed kill window or a real refusal allowed")
    valid = max(len(invalid), 1) + 1
    if x.get("attempt") != valid:
        problems.append(f"valid attempt {x.get('attempt')}, {valid} expected")
    if "failure" in x:
        problems.append(f"failure {x['failure']!r}")
    if not x.get("findings"):
        problems.append("no duplicate, loss or revision-gap finding")
    if problems:
        print(f"theta self-test {run}: FAIL: " + "; ".join(problems))
        return 1
    more = "".join(f", attempt {no} invalid ({'a real refusal' if REAL_REFUSAL.fullmatch(a['reason']) else 'a checkpoint completed before the kill'})"
                   for no, a in enumerate(invalid, 1) if no > 1)
    print(f"theta self-test {run}: PASS: attempt 1 refused by the self-test and recorded invalid{more}, attempt {valid} valid, findings {x['findings']}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1], sys.argv[2]))
