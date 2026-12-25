"""Joining (tightening) records of Muninn's Q-wire event v2 (``docs/contracts/upstream/q-wire-event-v2.md``, a draft), read independently
of forseti-core. A joining record is an event, never a sample: it is judged at the door against the device's governed definition or the
contract's intake table, gets one ledger row and takes no part in any sample rule. What the message shows by itself was checked by the
bridge; the checks that can be repeated on the ``ot.messages`` record are repeated here."""
from __future__ import annotations

import hashlib
import json
import re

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
_INTEGERS = {"Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64"}
_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class BadDefinition(ValueError):
    """``joiningDefinitions`` cannot be used: the run must not start."""


def definitions_of(texts: dict | None, pins: dict, catalog: set) -> dict:
    """device -> {member name: type} from ``joiningDefinitions`` (device -> the text of its governed definition), each checked against
    the digest pinned for that device. A device with a member in the rule is a sample device and cannot be one of these."""
    out = {}
    if texts is not None and not isinstance(texts, dict):
        raise BadDefinition("joiningDefinitions is not an object")
    for device, text in (texts or {}).items():
        if not isinstance(text, str) or hashlib.sha256(text.encode("utf-8")).hexdigest() != pins.get(device, {}).get("sha256"):
            raise BadDefinition(f"{device}: not the definition pinned for it")
        if device in catalog:
            raise BadDefinition(f"{device}: a device of the rule's members")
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
        out[device] = types
    return out


def _fits(value, kind: str) -> bool:
    if kind == "String":
        return isinstance(value, str)
    if kind == "Boolean":
        return isinstance(value, bool)
    if kind in _INTEGERS:
        return isinstance(value, int) and not isinstance(value, bool)
    if kind in ("Float", "Double"):
        return isinstance(value, (int, float)) and not isinstance(value, bool)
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
