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
        """The event ``Time``: of a rejected one as reported, None when missing or outside the integers a row can carry."""
        if self.kind == RESULT:
            return self.time
        t = self.get("Intake/EventTime")
        return int(t) if t is not None and 0 <= int(t) < 2**53 else None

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


def _coverage(numbers: dict, live: list) -> dict:
    """The numbers of one device. ``numbers``: (stream, seq) -> its records. A hole in ``sample_seq`` is a record that did not arrive; a
    hole in ``SequenceNumber`` between two results in event-time order is only a hint (E29)."""
    streams = []
    for stream in sorted({s for s, _ in numbers}):
        seqs = [q for s, q in numbers if s == stream]
        clash = [q for q in seqs if len({r.content for r in numbers[(stream, q)]}) > 1]
        unread = [q for q in seqs if q not in clash and not numbers[(stream, q)][0].understood]
        streams.append({"sampleStream": stream, "highest": max(seqs), "missing": _pairs(_without([[0, max(seqs)]], seqs)), "conflicts": _pairs(_ranges(clash)),
                        "notUnderstood": _pairs(_ranges(unread))})
    counted = [r for r in live if r.sequence is not None]
    points = sorted({(r.happened, r.sequence) for r in counted if r.happened is not None})
    jumps = [[a + 1, b - 1] for (_, a), (_, b) in zip(points, points[1:]) if b > a + 1]
    gaps = _without(jumps, [r.sequence for r in counted])
    return {"streams": streams, "sequenceGaps": [{"from": str(lo), "to": str(hi)} for lo, hi in gaps]}


def _pairs(ranges: list) -> list:
    return [{"from": lo, "to": hi} for lo, hi in ranges]


def rows(records: list, visits: list, tol_e: int, tol_l: int) -> dict:
    """key JSON -> body for the records of one station's joining devices: ``records`` is (value, understood) of each delivered record
    that is neither malformed nor of another definition; ``visits`` the station's visits. A record whose number carries two contents
    proves nothing (W23): its rows stay and lose it. Nothing here depends on the order of arrival."""
    numbers: dict[tuple, dict] = {}   # source -> number -> records
    for value, understood in records:
        r = _Record(value, understood)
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
        out[_key({"kind": "coverage", **base})] = _coverage(of, live)
    return out


def _key(key: dict) -> str:
    return canon.canonical_bytes(key).decode("utf-8")
