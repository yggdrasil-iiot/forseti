"""Joining records of Q-wire event v2 at the door of stage 1: judged against the contract, kept out of every sample rule."""
from __future__ import annotations

import copy
import hashlib
import json
import re

import pytest

from forseti_oracle import joining
from forseti_oracle.inputs import MESSAGES, OCCUPANCY, SESSIONS

from .driver import BIRTH, EDGE, L, NR1, ROOT, S1, SMOKE_DEFINITIONS, T, Driver, arrival, departure

CASES = json.loads((ROOT / "docs" / "contracts" / "upstream" / "q-wire-event-v2-cases.json").read_text(encoding="utf-8"))
MESSAGE = {c["id"]: c for c in CASES["messages"]}
DEVICE = S1 + ":joining1"   # under station1 on purpose: its records must still not touch that station
TEXT = CASES["governed_definition"]
SHA = hashlib.sha256(TEXT.encode("utf-8")).hexdigest()
PINS = {**SMOKE_DEFINITIONS, DEVICE: {"templateRef": "Test-JoiningResult", "version": "1.0.0", "sha256": SHA}}
U1 = "UNIT0000000000001"

# malformed on the wire in a way the ot.messages record no longer shows: the bridge refuses these (QWireJoiningTest)
BRIDGE_ONLY = {"stream-absent-from-one", "stream-differs", "stream-of-another-type", "number-absent-from-one", "number-differs",
               "number-of-another-type", "number-negative", "number-too-large", "historical-on-some", "replay-hash-absent-from-one",
               "replay-hash-absent-from-all", "replay-hash-differs", "replay-hash-of-another-definition", "record-kind-absent-from-one",
               "record-kind-differs", "unknown-kind-with-a-broken-number"}


def record(case, seq=2, device=DEVICE, **over):
    """The ``ot.messages`` record of a shared case, written from the field list of the design (Process messages)."""
    props = case["metrics"][0].get("properties", {})
    v = {"edge": EDGE, "device": device, "birthPublishTs": BIRTH, "bdSeq": 0, "seq": seq, "publishTs": T, "bridgeReceivedAt": T + 5,
         "definitionSha256": SHA}
    for wire, field in (("sample_stream", "sampleStream"), ("sample_seq", "sampleSeq"), ("record_kind", "recordKind")):
        if wire in props:
            v[field] = props[wire]["value"]
    if "recordKind" in v:
        v["group"] = "plant"
    v["members"] = []
    for m in case["metrics"]:
        x = {"metric": m["name"], "value": None if m.get("is_null") else m["value"]}
        if "timestamp" in m:
            x["sourceTs"] = m["timestamp"]
        if "missing_reason" in m.get("properties", {}):
            x["missingReason"] = m["properties"]["missing_reason"]["value"]
        x["type"] = m["type"]
        v["members"].append(x)
    return {**v, **over}


def driver(registered=True, pins=None):
    d = Driver(definitions=PINS if pins is None else pins)
    if registered:
        d.stage.joining = joining.definitions_of({DEVICE: TEXT}, PINS, d.stage.catalog)
    return d


def judged(d, value, topic=MESSAGES):
    d.input(topic, value)
    d.cut(T)
    (x,) = [x for x in d.result.dispositions]
    return x


def test_the_definition_text_is_the_one_the_cases_pin():
    assert SHA == CASES["definition_sha256"]


@pytest.mark.parametrize("cid", sorted(set(MESSAGE) - BRIDGE_ONLY))
def test_every_shared_case_is_judged_as_the_contract_expects(cid):
    x = judged(driver(), record(MESSAGE[cid]))
    want = {"accepted": ("accepted", "outside-sample-rules"), "malformed": ("rejected", "schema-invalid"),
            "not-understood": ("rejected", "not-understood")}[MESSAGE[cid]["expect"]]
    assert (x.disposition, x.reason) == want, x.refs
    assert x.part == "message" and ("check" in x.refs) == (x.reason == "schema-invalid")


@pytest.mark.parametrize("cid, refs", [
    ("result-complete", {"recordKind": "joining-result"}),
    ("idle", {"recordKind": "intake-coverage", "entry": "idle"}),
    ("lost-unknown-reason", {"recordKind": "intake-coverage", "entry": "lost",
                             "intakeReason": next(m["value"] for m in MESSAGE["lost-unknown-reason"]["metrics"] if m["name"] == "Intake/Reason")}),
    ("unknown-entry", {"recordKind": "intake-coverage", "entry": "not-in-this-version"}),
    ("unknown-record-kind", {"recordKind": "not-in-this-version"}),
    ("result-lacks-a-member", {"check": "members"}),
    ("rejected-time-of-another-type", {"check": "Intake/EventTime"}),
])
def test_the_ledger_says_what_the_record_was_or_which_check_failed(cid, refs):
    assert judged(driver(), record(MESSAGE[cid])).refs == refs


def test_an_unregistered_device_and_another_definition_are_refused():
    ok = MESSAGE["result-complete"]
    assert judged(driver(registered=False), record(ok)).reason == "unknown-device"
    assert judged(driver(), record(ok, definitionSha256="0" * 64)).reason == "definition-mismatch"
    # a sample device never becomes a joining device by sending record_kind
    assert judged(driver(), record(ok, device=NR1, definitionSha256=PINS[NR1]["sha256"])).reason == "unknown-device"


def test_a_value_that_does_not_fit_its_type_is_refused():
    v = record(MESSAGE["result-complete"])
    for metric, bad in (("Torque", "120.5"), ("IsPartial", 0), ("ResultEvaluation", 1.5), ("ResultId", 7)):
        w = copy.deepcopy(v)
        next(m for m in w["members"] if m["metric"] == metric)["value"] = bad
        assert judged(driver(), w).refs == {"check": metric}


def visit(extra=()):
    d = driver()
    d.input(OCCUPANCY, arrival("A", T, U1))
    d.input(OCCUPANCY, departure("Ad", T + 20_000, U1, S1, "A"))
    d.scans(T - 2000, T + 25_000)
    for topic, v in extra:
        d.input(topic, v)
    d.cut()
    d.cut(T + 20_000 + L)
    return d


def test_joining_records_and_their_sessions_leave_every_verdict_as_it_was():
    late = [record(c, seq=i + 2) for i, c in enumerate(CASES["messages"]) if c["id"] not in BRIDGE_ONLY]
    for v in late:                       # times far beyond the visit: they would push W1 and settle or expire it
        for m in v["members"]:
            if "sourceTs" in m:
                m["sourceTs"] += 10**12
    down = {"edge": EDGE, "device": DEVICE, "birthPublishTs": BIRTH, "bdSeq": 0, "kind": "session-down", "atSeq": 9, "payload": {"from": T + 5000, "to": None}}
    plain, mixed = visit(), visit([(MESSAGES, v) for v in late if "recordKind" in v] + [(SESSIONS, down)])
    assert mixed.result.work_records == plain.result.work_records and mixed.result.samples == plain.result.samples
    assert mixed.cuts == plain.cuts, "no joining record moves W1"
    (s,) = [x for x in mixed.result.dispositions if x.input_kind == SESSIONS]
    assert (s.disposition, s.reason) == ("accepted", "outside-sample-rules")


def test_an_unusable_definition_stops_the_run():
    catalog = driver().stage.catalog
    assert joining.definitions_of(None, PINS, catalog) == {}

    def pin(text, device=DEVICE):
        return {device: text}, {device: {"sha256": hashlib.sha256(text.encode()).hexdigest()}}
    for texts, pins, why in (
            ({DEVICE: TEXT + " "}, PINS, "pinned"), ({DEVICE: TEXT}, {}, "pinned"), (*pin(TEXT, NR1), "rule's members"),
            (*pin(TEXT.replace("Torque", "Intake/Torque")), "member Intake/Torque"), (*pin(TEXT.replace('"IsPartial"', '"Partial"')), "IsPartial"),
            (*pin("{}"), "governed definition"), ([], PINS, "object")):
        with pytest.raises(joining.BadDefinition, match=re.escape(why)):
            joining.definitions_of(texts, pins, catalog)
