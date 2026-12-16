"""Checks one negative-control run of the core gate, as CI runs it (owner decision of 2026-11-12).

usage: python -I scripts/check-control-report.py <report.json> <exit code> <control> <shard | aggregate | live>

Passes (exit 0) only when the gate's exit code is 1, or 0 for a shard run that owns none of the control's intended ids (a shard that
only feeds an aggregate id, which the aggregate control run then proves); the report is that control's run of that shard (kind
negative-control, layout shard) or its aggregate control run (layout aggregate); its exit field is the exit code; its intended ids
(intendedFailures, the ones this run evaluates) are a subset of its failed ids; and its control verdict holds (no crash, no missing
run, every cut compared with the oracle, every intended id failed). Prints one line either way.

With the layout live it checks one run of the live replay of test F1-06 (forseti gate --engine <name> --live-recording <dir>, report
kind forseti-live-replay; docs/FLINK-GATE.md). The control none is the replay itself: exit 0, passed, every criterion true, no missing
cut, cuts compared above 0. Any other control (drop-cut-<engine>, drop-cut-oracle, drop-cut-both) must exit 1, not pass, name that
control, report its dropped cut as the only missing cut, missing from exactly the sides it removed it from, and hold its verdict (no
crash, every other criterion true). With --reference-sha256 <hex> the report's reference must be the one registered with that SHA-256.
"""
import json
import sys


def live(path, rc, control, sha):
    """The live replay layout; returns the exit code."""
    problems = []
    try:
        with open(path, encoding="utf-8") as f:
            r = json.load(f)
    except (OSError, ValueError) as e:
        print(f"live replay {control}: no readable report ({e}); the gate exited {rc}")
        return 1
    cuts = r.get("cuts") or {}
    missing = cuts.get("missingCutIds")
    criteria = r.get("criteria") or {}
    if r.get("kind") != "forseti-live-replay":
        problems.append(f"kind {r.get('kind')}")
    if sha is not None and (r.get("reference") or {}).get("sha256") != sha:
        problems.append(f"reference {(r.get('reference') or {}).get('sha256')}, registered {sha}")
    if (r.get("reference") or {}).get("problems"):
        problems.append(f"reference problems {r['reference']['problems']}")
    if control == "none":
        if rc != 0:
            problems.append(f"exited {rc}, expected 0")
        if r.get("passed") is not True or "control" in r:
            problems.append(f"passed {r.get('passed')}, control {r.get('control')}")
        if not criteria or not all(v is True for v in criteria.values()):
            problems.append(f"criteria {criteria}")
        if missing != []:
            problems.append(f"missing cuts {missing}")
        if not (r.get("comparison") or {}).get("cutsCompared", 0) > 0:
            problems.append("no cut compared")
        detail = f"{len((cuts.get('lists') or {}).get('reference') or [])} cuts, {(r.get('comparison') or {}).get('rowsCompared')} rows compared"
    else:
        verdict = r.get("control") or {}
        if rc != 1:
            problems.append(f"exited {rc}, expected 1")
        if r.get("passed") is not False:
            problems.append(f"passed {r.get('passed')}")
        if verdict.get("name") != control:
            problems.append(f"control {verdict.get('name')}")
        dropped = verdict.get("droppedCutId")
        if dropped is None or missing != [dropped]:
            problems.append(f"missing cuts {missing}, dropped {dropped}")
        lp = [p for p in cuts.get("listProblems") or [] if p.get("cutId") == dropped and "missingFrom" in p]
        if len(lp) != 1 or lp[0].get("missingFrom") != verdict.get("sides"):
            problems.append(f"cut {dropped} is not missing from exactly {verdict.get('sides')}: {cuts.get('listProblems')}")
        if r.get("crash"):
            problems.append(f"crashed: {r.get('crash')}")
        if verdict.get("held") is not True:
            problems.append(f"control verdict does not hold: {verdict.get('problems')}")
        detail = f"cut {dropped} missing from {verdict.get('sides')}"
    if problems:
        print(f"live replay {control}: FAILED: " + "; ".join(problems))
        return 1
    print(f"live replay {control}: exit {rc}, {detail}, verdict held")
    return 0


def main(argv):
    if len(argv) == 7 and argv[4] == "live" and argv[5] == "--reference-sha256":
        return live(argv[1], int(argv[2]), argv[3], argv[6])
    if len(argv) == 5 and argv[4] == "live":
        return live(argv[1], int(argv[2]), argv[3], None)
    if len(argv) != 5:
        print(__doc__.strip().splitlines()[2])
        return 2
    path, rc, control, shard = argv[1], int(argv[2]), argv[3], argv[4]
    problems = []
    try:
        with open(path, encoding="utf-8") as f:
            r = json.load(f)
    except (OSError, ValueError) as e:
        print(f"{control} on {shard}: no readable report ({e}); the gate exited {rc}")
        return 1
    intended = r.get("intendedFailures") or []
    failed = set(r.get("failed") or [])
    verdict = r.get("control") or {}
    layout = "aggregate" if shard == "aggregate" else "shard"
    if rc not in ((1,) if intended else (0, 1)):
        problems.append(f"exited {rc}, expected 1" if intended else f"exited {rc}, expected 0 or 1")
    if r.get("exit") != rc:
        problems.append(f"report exit {r.get('exit')}, the process exited {rc}")
    if r.get("kind") != "negative-control" or r.get("negativeControl") != control:
        problems.append(f"kind {r.get('kind')}, negativeControl {r.get('negativeControl')}")
    if r.get("layout") != layout or (layout == "shard" and r.get("shard") != shard):
        problems.append(f"layout {r.get('layout')}, shard {r.get('shard')}")
    if layout == "aggregate" and not intended:
        problems.append("an aggregate control run without an intended aggregate id")
    missing = [i for i in intended if i not in failed]
    if missing:
        problems.append(f"intended {missing} not failed")
    if verdict.get("held") is not True:
        problems.append(f"control verdict does not hold: {verdict.get('problems')}")
    if any(g.get("state") != "isolated" for g in r.get("generations") or []):
        problems.append("a generation that is not isolated")
    where = f"{control} on {shard}"
    if problems:
        print(f"{where}: FAILED: " + "; ".join(problems))
        return 1
    print(f"{where}: exit {rc}, intended {intended} in failed ({len(failed)} failed), verdict held")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
