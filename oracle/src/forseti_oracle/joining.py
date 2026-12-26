"""Joining (tightening) records of Muninn's Q-wire event v2 (``docs/contracts/upstream/q-wire-event-v2.md``, a draft), read independently
of forseti-core. A joining record is an event, never a sample: it is judged at the door against the device's governed definition or the
contract's intake table, gets one ledger row and takes no part in any sample rule. What the message shows by itself was checked by the
bridge; the checks that can be repeated on the ``ot.messages`` record are repeated here.

``rows`` then says what the records of one station show together (rule sheet S13): which result each ``ResultId`` stands for, which
visit it belongs to, what the intake reported, and which numbers are missing. No row ever says that every result arrived."""
from __future__ import annotations

import bisect
import hashlib
import json
import math
import re

from forseti_oracle import canon

RESULT, INTAKE, DECLARATION = "joining-result", "intake-coverage", "declaration"
ENTRY, REASON, CONFIG = "Intake/Entry", "Intake/Reason", "Intake/ConfigSha256"

# the intake table: entry -> metric -> (type, may be missing)
_ENTRY = {ENTRY: ("String", False)}
INTAKE_TABLE = {
    "opened": {**_ENTRY, CONFIG: ("String", False)},
    "idle": _ENTRY,
    "lost": {**_ENTRY, REASON: ("String", False)},
    "rejected": {**_ENTRY, REASON: ("String", False), "Intake/EventTime": ("Int64", True), "Intake/ResultId": ("String", True),
                 "Intake/SequenceNumber": ("String", True)},
}
_INTEGERS = {**{f"Int{b}": (-2**(b - 1), 2**(b - 1) - 1) for b in (8, 16, 32, 64)}, **{f"UInt{b}": (0, 2**b - 1) for b in (8, 16, 32, 64)}}
# the members S13 reads, by the names the first real definition has yet to confirm; one that is there has this type
VEHICLE, SEQUENCE, SIMULATED, OFFLINE = "VehicleId", "SequenceNumber", "IsSimulated", "IsGeneratedOffline"
_ROLES = {VEHICLE: "String", SEQUENCE: "String", SIMULATED: "Boolean", OFFLINE: "Boolean"}
_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class BadDefinition(ValueError):
    """``joiningDefinitions`` cannot be used: the run must not start."""


def definitions_of(texts: dict | None, pins: dict, catalog: set, station_of) -> dict:
    """device -> {member name: type} from ``joiningDefinitions`` (device -> the text of its governed definition), each checked against
    the digest pinned for that device. A device with a member in the rule is a sample device and cannot be one of these; one under no
    station of the rule has no visits its results could belong to."""
    out = {}
    if texts is not None and not isinstance(texts, dict):
        raise BadDefinition("joiningDefinitions is not an object")
    for device, text in (texts or {}).items():
        if not isinstance(text, str) or hashlib.sha256(text.encode("utf-8")).hexdigest() != pins.get(device, {}).get("sha256"):
            raise BadDefinition(f"{device}: not the definition pinned for it")
        if device in catalog:
            raise BadDefinition(f"{device}: a device of the rule's members")
        if station_of(device) is None:
            raise BadDefinition(f"{device}: under no station of the rule")
        types = {}
        try:
            for m in json.loads(text)["members"]:
                if m["name"].startswith("Intake/") or m["name"] in types:
                    raise BadDefinition(f"{device}: member {m['name']}")
                types[m["name"]] = m["type"]
        except (json.JSONDecodeError, KeyError, TypeError, AttributeError) as e:
            raise BadDefinition(f"{device}: not a governed definition") from e
        if types.get("ResultId") != "String" or types.get("IsPartial") != "Boolean":   # E10
            raise BadDefinition(f"{device}: ResultId or IsPartial")
        for name, t in _ROLES.items():
            if types.get(name, t) != t:
                raise BadDefinition(f"{device}: {name} is not a {t}")
        out[device] = types
    return out


def _double(value) -> float:
    try:
        return float(value)
    except OverflowError:
        return math.inf if value >= 0 else -math.inf


def _fits(value, kind: str) -> bool:
    if kind == "String":
        return isinstance(value, str)
    if kind == "Boolean":
        return isinstance(value, bool)
    if kind in _INTEGERS:
        lo, hi = _INTEGERS[kind]
        return isinstance(value, int) and not isinstance(value, bool) and lo <= value <= hi
    if kind in ("Float", "Double"):
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(_double(value))
    return True


def judge(value: dict, types: dict) -> tuple[str, dict]:
    """(reason, refs) of one record of a joining device whose definition has the members ``types``; ``value`` is its JSON object, which
    has parsed as a process message."""
    kind = value.get("recordKind")
    if kind is None or kind == DECLARATION:
        return "schema-invalid", {"check": "recordKind"}
    if not isinstance(value.get("sampleStream"), str) or not _UUID.fullmatch(value["sampleStream"]):
        return "schema-invalid", {"check": "sampleStream"}
    metrics = {m["metric"]: m for m in value["members"]}
    times = [m.get("sourceTs") for m in value["members"]]
    if not times or any(isinstance(t, bool) or not isinstance(t, int) or not 0 <= t < 2**53 or t != times[0] for t in times):
        return "schema-invalid", {"check": "sourceTs"}
    refs = {"recordKind": kind}
    if kind == RESULT:
        table = {name: (t, True) for name, t in types.items()}
    elif kind == INTAKE:
        entry = metrics.get(ENTRY, {})
        if entry.get("type") != "String" or not isinstance(entry.get("value"), str):
            return "schema-invalid", {"check": ENTRY}
        refs["entry"] = entry["value"]
        table = INTAKE_TABLE.get(entry["value"])
        if table is None:
            return "not-understood", refs
    else:
        return "not-understood", refs
    if metrics.keys() != table.keys():
        return "schema-invalid", {"check": "members"}
    for name in sorted(table):
        kind_of, optional = table[name]
        v = metrics[name].get("value")
        if metrics[name].get("type") != kind_of or not (optional if v is None else _fits(v, kind_of)):
            return "schema-invalid", {"check": name}
    if CONFIG in table and not _SHA256.fullmatch(metrics[CONFIG]["value"]):
        return "schema-invalid", {"check": CONFIG}
    if REASON in table:
        refs["intakeReason"] = metrics[REASON]["value"]
    return "outside-sample-rules", refs


# --- S13: what the records of a station show together ------------------------------------------------------------------------------


def _plain(value, kind):
    """A value as the rows carry and compare it: an integer as its decimal digits unless its type is a floating one (a UInt64 is not
    safe as a JSON number), any other number as a binary64."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int) and kind not in ("Float", "Double"):
        return str(value)
    if isinstance(value, (int, float)):
        x = _double(value)
        return x if math.isfinite(x) else "Infinity" if x > 0 else "-Infinity"
    if isinstance(value, list):
        return [_plain(x, None) for x in value]
    return {k: _plain(x, None) for k, x in value.items()}


class _Record:
    """One record as delivered: its identity (W10), its content (W11) and what S13 reads of it."""

    def __init__(self, value: dict, understood: bool):
        self.source = (value["group"], value["edge"], value["device"])
        self.number = (value["sampleStream"], value["sampleSeq"])
        self.kind = value["recordKind"]
        self.understood = understood
        self.metrics = {m["metric"]: (m.get("type"), _plain(m.get("value"), m.get("type"))) for m in value["members"]}
        self.time = value["members"][0]["sourceTs"]
        self.content = canon.digest({"recordKind": self.kind, "members": {m["metric"]: {
            f: _plain(m.get(f), m.get("type") if f == "value" else None)
            for f in ("type", "value", "missingReason", "uaStatusCode", "quality", "sourceTs", "serverTs")} for m in value["members"]}})

    def get(self, metric: str):
        return self.metrics.get(metric, (None, None))[1]

    @property
    def result_id(self):
        """The key of a result, None when it has none that names one result (absent, empty or ``NA``)."""
        r = self.get("ResultId")
        return None if r in (None, "", "NA") else r

    @property
    def happened(self):
        """The event ``Time``: of a rejected one as reported, None when missing or outside the integers a row can carry. A
        record that is not understood has none: nothing is read of it but its number (E31)."""
        if self.kind == RESULT:
            return self.time
        if not self.understood:
            return None
        t = self.get("Intake/EventTime")
        return int(t) if t is not None and 0 <= int(t) < 2**53 else None

    @property
    def last(self):
        """The later of the record's own time and the event time that ties it to visits: whether it is late and how long it stays go by it."""
        return self.time if self.happened is None else max(self.time, self.happened)

    @property
    def sequence(self):
        s = self.get(SEQUENCE if self.kind == RESULT else "Intake/SequenceNumber")
        return int(s) if s is not None and re.fullmatch(r"0|[1-9][0-9]{0,19}", s) and int(s) < 2**64 else None


def _ranges(numbers) -> list:
    """The numbers as disjoint, ascending, inclusive [from, to]."""
    out = []
    for n in sorted(set(numbers)):
        if out and out[-1][1] == n - 1:
            out[-1][1] = n
        else:
            out.append([n, n])
    return out


def _without(ranges: list, numbers) -> list:
    """The union of inclusive ranges less some numbers, as disjoint ascending ranges."""
    have = sorted(set(numbers))
    out, at = [], None
    for lo, hi in sorted(ranges):
        lo = lo if at is None else max(lo, at)
        for n in have[bisect.bisect_left(have, lo):bisect.bisect_right(have, hi)]:
            if lo < n:
                out.append([lo, n - 1])
            lo = n + 1
        if lo <= hi:
            out.append([lo, hi])
        at = hi + 1 if at is None else max(at, hi + 1)
    joined = []
    for lo, hi in out:
        if joined and joined[-1][1] == lo - 1:
            joined[-1][1] = hi
        else:
            joined.append([lo, hi])
    return joined


def _place(vehicle: str, t: int, visits: list, tol_e: int, tol_l: int):
    """(visit, reason) of one event time for the vehicle the result names: the number decides, the time only confirms."""
    def inside(v):
        lo, hi = v.window(tol_e, tol_l)
        return lo <= t < hi
    mine = [v for v in visits if v.unit_id == vehicle]
    live = [v for v in mine if v.retraction is None and inside(v)]
    if len(live) == 1:
        return live[0], None
    if live:
        return None, "ambiguous"
    if any(v.retraction is None and inside(v) for v in visits if v.unit_id != vehicle):
        return None, "vehicle-mismatch"
    if any(v.retraction is not None and inside(v) for v in mine):
        return None, "visit-retracted"
    return None, "outside-visit" if any(v.retraction is None for v in mine) else "no-visit"


def _result(records: list, visits: list, tol_e: int, tol_l: int) -> dict:
    """E28 and the visit of one result; ``records``: those of its key whose number is in no conflict."""
    contents: dict[str, dict] = {}
    for r in records:
        partial = r.get("IsPartial") is True
        members = [{"name": n, "type": k, "value": v} for n, (k, v) in sorted(r.metrics.items()) if n != "IsPartial"]
        c = contents.setdefault(canon.digest({"partial": partial, "members": members}), {"partial": partial, "members": members, "times": set(), "records": set()})
        c["times"].add(r.time)
        c["records"].add(r.number)
    finals = [k for k, c in contents.items() if not c["partial"]]
    if not contents:
        conclusion, used = "withdrawn", None
    elif len(contents) == 1:
        conclusion, used = "one-result", next(iter(contents))
    elif len(finals) == 1:
        conclusion, used = "final-used", finals[0]
    else:
        conclusion, used = ("result-conflict" if finals else "partials-kept"), None
    of = {m["name"]: m["value"] for m in contents[used]["members"]} if used is not None else {}
    vehicle = of.get(VEHICLE) or None
    visit = None
    if used is None:
        reason = "undecided"
    elif of.get(SIMULATED) is True:
        reason = "simulated"
    elif vehicle is None:
        reason = "no-vehicle"
    else:
        places = [_place(vehicle, t, visits, tol_e, tol_l) for t in contents[used]["times"]]
        visit, reason = places[0]
        if any(v is not visit or why != reason for v, why in places):
            visit, reason = None, "ambiguous"
    return {"conclusion": conclusion, "state": "unattributed" if visit is None else "attributed", "reason": reason,
            "attributedTo": None if visit is None else visit.ref, "vehicleId": vehicle, "simulated": of.get(SIMULATED), "generatedOffline": of.get(OFFLINE),
            "contents": [{"partial": c["partial"], "used": k == used, "eventTimes": sorted(c["times"]),
                          "records": [{"sampleStream": s, "sampleSeq": q} for s, q in sorted(c["records"])], "members": c["members"]}
                         for k, c in sorted(contents.items())]}


def _intake(records: list, visits: list, tol_e: int, tol_l: int) -> dict:
    """What one ``opened``, ``lost``, ``rejected`` or result without a ``ResultId`` reports; ``records`` empty when its number is in
    conflict. A visit a rejected result may belong to is listed at both ends of its window, so none is left out (E27)."""
    if not records:
        return {"conclusion": "withdrawn", "entry": None, "intakeReason": None, "configSha256": None, "eventTime": None, "resultId": None,
                "sequenceNumber": None, "visits": []}
    r = records[0]
    t = r.happened
    touched = []
    for v in visits:
        lo, hi = v.window(tol_e, tol_l)
        if t is not None and v.retraction is None and lo <= t <= hi:
            touched.append(v.ref)
    result = r.kind == RESULT
    return {"conclusion": "reported", "entry": "result-without-id" if result else r.get(ENTRY), "intakeReason": r.get(REASON), "configSha256": r.get(CONFIG),
            "eventTime": t, "resultId": r.get("ResultId" if result else "Intake/ResultId"),
            "sequenceNumber": r.get(SEQUENCE if result else "Intake/SequenceNumber"),
            "visits": sorted(touched, key=canon.canonical_bytes)}


def _verdicts(numbers: dict) -> dict:
    """(stream, seq) -> what its records show of the number: ``conflict``, ``unread`` or ``read``."""
    return {n: "conflict" if len({r.content for r in rs}) > 1 else "read" if rs[0].understood else "unread" for n, rs in numbers.items()}


def _coverage(numbers: dict, live: list, past: dict, late: set, sequences: set) -> dict:
    """The numbers of one device. ``numbers``: (stream, seq) -> its records; ``past``: the verdict of each number whose records are no
    longer kept; ``late``: the numbers of the records that came too late; ``sequences``: the SequenceNumbers seen in either. A hole in
    ``sample_seq`` is a record that did not arrive; a hole in ``SequenceNumber`` between two kept results in event-time order is only a
    hint (E29)."""
    of = {**past, **_verdicts(numbers)}
    streams = []
    for stream in sorted({s for s, _ in [*of, *late]}):
        def those(*verdicts):
            return [q for (s, q), v in of.items() if s == stream and v in verdicts]
        after = [q for s, q in late if s == stream]
        seqs = those("read", "unread", "conflict") + after
        streams.append({"sampleStream": stream, "highest": max(seqs), "missing": _pairs(_without([[0, max(seqs)]], seqs)), "conflicts": _pairs(_ranges(those("conflict"))),
                        "notUnderstood": _pairs(_ranges(those("unread"))), "late": _pairs(_ranges(after))})
    counted = [r for r in live if r.sequence is not None]
    points = sorted({(r.happened, r.sequence) for r in counted if r.happened is not None})
    jumps = [[a + 1, b - 1] for (_, a), (_, b) in zip(points, points[1:]) if b > a + 1]
    gaps = _without(jumps, [r.sequence for r in counted] + [s for s in sequences if s is not None])
    return {"streams": streams, "sequenceGaps": [{"from": str(lo), "to": str(hi)} for lo, hi in gaps]}


def _pairs(ranges: list) -> list:
    return [{"from": lo, "to": hi} for lo, hi in ranges]


def rows(records: list, visits: list, tol_e: int, tol_l: int) -> dict:
    """key JSON -> body for the records of one station's joining devices: ``records`` is (value, understood) of each delivered record
    that is neither malformed nor of another definition; ``visits`` the station's visits. A record whose number carries two contents
    proves nothing (W23): its rows stay and lose it. Nothing here depends on the order of arrival."""
    return _rows([_Record(value, understood) for value, understood in records], visits, tol_e, tol_l)


def _rows(records: list, visits: list, tol_e: int, tol_l: int, past={}, late={}, sequences={}) -> dict:
    """``rows`` of the kept records; ``past``, ``late`` and ``sequences``: per source, what ``_coverage`` reads of the others."""
    numbers: dict[tuple, dict] = {source: {} for source in [*past, *late]}   # source -> number -> records
    for r in records:
        numbers.setdefault(r.source, {}).setdefault(r.number, []).append(r)
    out = {}
    for source, of in numbers.items():
        base = dict(zip(("group", "edge", "device"), source))
        live, results, intake = [], {}, {}
        for number, rs in of.items():
            sound = len({r.content for r in rs}) == 1
            for r in rs:
                if not r.understood:
                    continue
                if r.kind == RESULT and r.result_id is not None:
                    entry = results.setdefault(r.result_id, [])
                elif r.kind == RESULT or r.get(ENTRY) != "idle":
                    entry = intake.setdefault(number, [])
                else:
                    continue
                if sound:
                    entry.append(r)
                    live.append(r)
        for rid, rs in results.items():
            out[_key({"kind": "result", **base, "resultId": rid})] = _result(rs, visits, tol_e, tol_l)
        for (stream, seq), rs in intake.items():
            out[_key({"kind": "intake", **base, "sampleStream": stream, "sampleSeq": seq})] = _intake(rs, visits, tol_e, tol_l)
        out[_key({"kind": "coverage", **base})] = _coverage(of, live, past.get(source, {}), late.get(source, set()), sequences.get(source, set()))
    return out


def _names(r: _Record) -> set:
    """What ties a record to others: its number and, for a result, its ResultId."""
    out = {(r.source, "number", r.number)}
    if r.kind == RESULT and r.result_id is not None:
        out.add((r.source, "result", r.result_id))
    return out


def _late_row(r: _Record) -> tuple | None:
    """(key, body) of the row that reports a late record; None for one that has nothing but its number to report."""
    if not r.understood or r.kind == INTAKE and r.get(ENTRY) == "idle":
        return None
    body = {**_intake([r], [], 0, 0), "conclusion": "late"}
    if r.kind == RESULT and r.result_id is not None:
        body["entry"] = "result"
    return _key({"kind": "intake", **dict(zip(("group", "edge", "device"), r.source)), "sampleStream": r.number[0], "sampleSeq": r.number[1]}), body


def _together(records: list, some: list) -> list:
    """The records that share a name with one of ``some``, directly or through others."""
    by_name: dict = {}
    for r in records:
        for n in _names(r):
            by_name.setdefault(n, []).append(r)
    todo, reached = [n for r in some for n in _names(r)], set()
    out = {}
    while todo:
        n = todo.pop()
        if n in reached:
            continue
        reached.add(n)
        for r in by_name.get(n, []):
            if id(r) not in out:
                out[id(r)] = r
                todo.extend(_names(r))
    return list(out.values())


def rows_through(records: list, moments: list, at, visits: list, tol_e: int, tol_l: int, reach: int) -> dict:
    """``rows`` when records are kept only for the correction horizon. ``records``: (moment, value, understood) in the order they are read;
    ``moments``: (moment, admissionW) of every progress that brought something, and last (None, W1) for now; ``at(moment, W1)``: the
    station's visits as that moment found them (None: as they are now), and the windows [from, to] of those still online; ``visits``: the
    visits now; ``reach``: how long after its last time a record can still meet a visit that changes.

    A record is done when ``last + reach`` is past and no online visit's window holds its event time. Records that share a number or a
    result go together, once all of them are done: their rows stay as that moment had them, and their numbers are remembered. A record that
    comes after ``last + reach``, or whose number or result has gone, changes no such row and is reported as late. A copy of a kept record
    is no other record, whenever it comes."""
    kept: dict[tuple, _Record] = {}
    gone_names: set = set()
    past: dict[tuple, dict] = {}
    late: dict[tuple, set] = {}
    sequences: dict[tuple, set] = {}     # source -> the SequenceNumbers seen in records no longer kept or late
    frozen: dict[str, dict] = {}
    reports: dict[str, dict] = {}
    by_moment: dict = {}
    for moment, value, understood in records:
        by_moment.setdefault(moment, []).append(_Record(value, understood))
    for moment, w in moments:
        if w is not None and any(r.last + reach <= w for r in kept.values()):
            seen, windows = at(moment, w)
            waiting = [r for r in kept.values()
                       if r.last + reach > w or r.happened is not None and any(lo <= r.happened <= hi for lo, hi in windows)]
            staying = {id(r) for r in _together(list(kept.values()), waiting)}
            leaving = {k: r for k, r in kept.items() if id(r) not in staying}
            if leaving:
                frozen.update({k: b for k, b in _rows(list(leaving.values()), seen, tol_e, tol_l).items() if json.loads(k)["kind"] != "coverage"})
                numbers: dict[tuple, dict] = {}
                for k, r in leaving.items():
                    numbers.setdefault(r.source, {}).setdefault(r.number, []).append(r)
                    gone_names |= _names(r)
                    del kept[k]
                for source, of in numbers.items():
                    verdicts = _verdicts(of)
                    past.setdefault(source, {}).update(verdicts)
                    sequences.setdefault(source, set()).update(of[n][0].sequence for n, v in verdicts.items() if v == "read")
        new = []
        for r in by_moment.get(moment, []):
            k = (r.source, r.number, r.content)
            if k in kept:
                continue
            if w is not None and r.last + reach <= w or _names(r) & gone_names:
                late.setdefault(r.source, set()).add(r.number)
                if r.understood:
                    sequences.setdefault(r.source, set()).add(r.sequence)
                new.append(r)
            else:
                kept[k] = r
        have = _rows(list(kept.values()), [], tol_e, tol_l).keys() | frozen.keys() if new else ()
        for r in new:
            row = _late_row(r)
            if row is not None and row[0] not in have:
                reports.setdefault(*row)
    return {**reports, **frozen, **_rows(list(kept.values()), visits, tol_e, tol_l, past, late, sequences)}


def _key(key: dict) -> str:
    return canon.canonical_bytes(key).decode("utf-8")
