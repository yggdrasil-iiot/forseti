"""Joining records of Q-wire event v2: judged against the contract at the door, kept out of every sample rule, and what the records of a
station show together (rule sheet S13)."""
from __future__ import annotations

import copy
import hashlib
import itertools
import json
import re

import pytest

from forseti_oracle import canon, joining, stage1
from forseti_oracle.inputs import MESSAGES, OCCUPANCY, SESSIONS

from .driver import BIRTH, EDGE, H, L, NR1, ROOT, S1, SMOKE_DEFINITIONS, T, Driver, arrival, declared, departure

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
        d.stage.joining = joining.definitions_of({DEVICE: TEXT}, PINS, d.stage.catalog, d.stage.station_of)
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
    for metric, bad in (("Torque", "120.5"), ("IsPartial", 0), ("ResultEvaluation", 1.5), ("ResultEvaluation", 2**31), ("Torque", 10**400), ("ResultId", 7)):
        w = copy.deepcopy(v)
        next(m for m in w["members"] if m["metric"] == metric)["value"] = bad
        assert judged(driver(), w).refs["check"] == metric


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
    stage = driver().stage
    assert joining.definitions_of(None, PINS, stage.catalog, stage.station_of) == {}

    def pin(text, device=DEVICE):
        return {device: text}, {device: {"sha256": hashlib.sha256(text.encode()).hexdigest()}}
    for texts, pins, why in (
            ({DEVICE: TEXT + " "}, PINS, "pinned"), ({DEVICE: TEXT}, {}, "pinned"), (*pin(TEXT, NR1), "rule's members"),
            (*pin(TEXT.replace("Torque", "Intake/Torque")), "member Intake/Torque"), (*pin(TEXT.replace('"IsPartial"', '"Partial"')), "IsPartial"),
            (*pin("{}"), "governed definition"), ([], PINS, "object"), (*pin(TEXT, "synthetic-site:line2"), "no station"),
            (*pin(TEXT.replace('"VehicleId","type":"String"', '"VehicleId","type":"Int32"')), "VehicleId is not a String"),
            (*pin(TEXT.replace('"IsSimulated","type":"Boolean"', '"IsSimulated","type":"Int32"')), "IsSimulated is not a Boolean")):
        with pytest.raises(joining.BadDefinition, match=re.escape(why)):
            joining.definitions_of(texts, pins, stage.catalog, stage.station_of)


# --- S13: what the records show together --------------------------------------------------------------------------------------------

STREAM = "3f0c2a52-6d0e-4c55-9d0b-0a6f5f1c7a01"
TYPES = {m["name"]: m["type"] for m in json.loads(TEXT)["members"]}
RESULT = {"ResultId": "R-1", "SequenceNumber": "41", "IsPartial": False, "IsSimulated": False, "ResultEvaluation": 1, "VehicleId": U1, "JointId": "J-07",
          "Torque": 120.5}
END = T + 20_000


def result(seq, t=T + 5000, device=DEVICE, stream=STREAM, **over):
    ms = []
    for name, v in {**RESULT, **over}.items():
        ms.append({"metric": name, "value": None if isinstance(v, dict) else v, "sourceTs": t, "type": TYPES[name], **({"missingReason": v["missing_reason"]} if isinstance(v, dict) else {})})
    return {**record(MESSAGE["result-complete"]), "device": device, "sampleStream": stream, "sampleSeq": seq, "publishTs": T + seq, "members": ms}


def intake(seq, entry, **over):
    fields = {"opened": {"Intake/ConfigSha256": "a" * 64}, "lost": {"Intake/Reason": "queue-overflow"}, "idle": {},
              "rejected": {"Intake/Reason": "undecodable", "Intake/EventTime": None, "Intake/ResultId": None, "Intake/SequenceNumber": None}}[entry]
    ms = [{"metric": k, "value": v, "sourceTs": T + 9999, "type": "Int64" if k == "Intake/EventTime" else "String"}
          for k, v in {"Intake/Entry": entry, **fields, **{"Intake/" + k: v for k, v in over.items()}}.items()]
    return {**result(seq), "recordKind": "intake-coverage", "members": ms}


def table(d):
    return {k["kind"] + ":" + str(k.get("resultId", k.get("sampleSeq", ""))): b for k, b in ((json.loads(k), b) for k, b in d.result.joining_results.items())}


def shown(values, two_visits=False):
    d = driver()
    d.input(OCCUPANCY, arrival("A", T, U1))
    d.input(OCCUPANCY, departure("Ad", END, U1, S1, "A"))
    if two_visits:
        d.input(OCCUPANCY, arrival("B", END + 300_000, U2))
    for v in values:
        d.input(MESSAGES, v)
    d.cut(T)
    assert {x.disposition for x in d.result.dispositions} == {"accepted"}
    return table(d)


U2 = "UNIT0000000000002"
A = {"mode": "occupancy-join", "source": "mes-line2", "arrivalEventId": "A"}


def verdict(b):
    return (b["conclusion"], b["state"], b["reason"], b["attributedTo"])


@pytest.mark.parametrize("case", CASES["results"], ids=lambda c: c["id"])
def test_every_shared_result_set_has_the_contracts_conclusion_in_every_order(case):
    values = [result(i, r["time"], r["device"], **{**r["metrics"]}) for i, r in enumerate(case["records"])]
    for v, r in zip(values, case["records"]):
        v["members"] = [m for m in v["members"] if m["metric"] in r["metrics"]]
    seen = set()
    for order in itertools.permutations(values):
        out = joining.rows([(v, True) for v in order], [], 0, 0)
        seen.add(canon.digest(out))
        got = {(k["device"], k["resultId"]): b for k, b in ((json.loads(k), b) for k, b in out.items()) if k["kind"] == "result"}
        assert len(got) == len(case["expect"])
        for e in case["expect"]:
            b = got[(e["device"], e["ResultId"])]
            assert b["conclusion"] == e["conclusion"]
            assert sorted(r["sampleSeq"] for c in b["contents"] if c["used"] for r in c["records"]) == e["used"]
            assert (b["reason"] == "undecided") == (e["used"] == [])
    assert len(seen) == 1, "the order of arrival changes nothing"


@pytest.mark.parametrize("case", CASES["sets"], ids=lambda c: c["id"])
def test_every_shared_set_shows_the_numbers_the_contract_names(case):
    d = driver()
    for i, m in enumerate(case["messages"]):
        d.input(MESSAGES, record(m, seq=i))
    d.cut(T)
    assert sum(x.reason == "schema-invalid" for x in d.result.dispositions) == case["refused"]
    streams = table(d)["coverage:"]["streams"]

    def named(field):
        return [{"stream": s["sampleStream"], "seq": q} for s in streams for r in s[field] for q in range(r["from"], r["to"] + 1)]
    assert (named("missing"), named("conflicts"), named("notUnderstood")) == (case["missing"], case["conflict"], case["not_understood"])
    for v in case.get("visits", []):
        x = stage1.Visit({"mode": "x"}, S1, U1, 1, v["from"], v["to"])
        out = joining.rows([(json.loads(y.raw), True) for y in d.delivered], [x], 0, 0)
        assert any(b.get("visits") for b in out.values()) == v["contains_rejected"]


@pytest.mark.parametrize("over, t, want", [
    ({}, T + 5000, ("one-result", "attributed", None, A)),
    ({"VehicleId": {"missing_reason": "not-provided"}}, T + 5000, ("one-result", "unattributed", "no-vehicle", None)),
    ({"VehicleId": ""}, T + 5000, ("one-result", "unattributed", "no-vehicle", None)),
    ({"VehicleId": U2}, T + 5000, ("one-result", "unattributed", "vehicle-mismatch", None)),
    ({"VehicleId": "UNKNOWN"}, T - 50_000, ("one-result", "unattributed", "no-visit", None)),
    ({}, END + 150_000, ("one-result", "unattributed", "outside-visit", None)),
    ({}, END + 305_000, ("one-result", "unattributed", "vehicle-mismatch", None)),
    ({"IsSimulated": True}, T + 5000, ("one-result", "unattributed", "simulated", None)),
    ({"IsPartial": True}, T + 5000, ("one-result", "attributed", None, A)),
])
def test_the_vehicle_number_decides_the_visit_and_the_time_only_confirms_it(over, t, want):
    assert verdict(shown([result(0, t, **over)], two_visits=True)["result:R-1"]) == want


def test_a_retracted_visit_takes_no_result_and_a_visit_that_comes_later_does():
    d = driver()
    d.input(MESSAGES, result(0))
    d.cut(T)
    assert verdict(table(d)["result:R-1"])[2] == "no-visit"
    d.input(OCCUPANCY, arrival("A", T, U1))
    d.cut(T)
    assert verdict(table(d)["result:R-1"]) == ("one-result", "attributed", None, A)
    d.input(OCCUPANCY, declared(arrival("A", T, U1), "urn:epcglobal:cbv:er:did_not_occur", T + 6000))
    d.cut(T)
    assert verdict(table(d)["result:R-1"])[1:] == ("unattributed", "visit-retracted", None)


def test_the_same_result_at_two_times_is_attributed_only_when_both_agree():
    assert verdict(shown([result(0), result(1, T + 6000)])["result:R-1"])[3] == A
    b = shown([result(0), result(1, END + 150_000)])["result:R-1"]
    assert verdict(b) == ("one-result", "unattributed", "ambiguous", None) and b["contents"][0]["eventTimes"] == [T + 5000, END + 150_000]


def test_rework_is_another_result_and_a_later_final_leaves_the_partial_as_history():
    rows = shown([result(0), result(1, T + 9000, ResultId="R-2", Torque=130.0), result(2, IsPartial=True, Torque=10.0)])
    assert rows["result:R-2"]["attributedTo"] == rows["result:R-1"]["attributedTo"] == A
    assert [(c["partial"], c["used"]) for c in sorted(rows["result:R-1"]["contents"], key=lambda c: c["partial"])] == [(False, True), (True, False)]


def test_a_number_with_two_contents_is_evidence_for_neither_in_any_order():
    a, b, other = result(0), result(0, ResultId="R-2"), intake(0, "lost")
    want = None
    for order in itertools.permutations([a, b, other, a]):
        rows = shown(order)
        assert {k: rows[k]["conclusion"] for k in ("result:R-1", "result:R-2", "intake:0")} == dict.fromkeys(("result:R-1", "result:R-2", "intake:0"), "withdrawn")
        assert rows["coverage:"]["streams"][0]["conflicts"] == [{"from": 0, "to": 0}] and rows["coverage:"]["streams"][0]["missing"] == []
        want = want or rows
        assert rows == want
    assert shown([a, b, result(1)])["result:R-1"]["conclusion"] == "one-result", "another record still shows it"


def test_a_rejected_result_marks_every_visit_it_may_belong_to_and_a_loss_marks_no_time():
    rows = shown([intake(0, "opened"), intake(1, "rejected", EventTime=T + 5000, ResultId="R-9", SequenceNumber="7"), intake(2, "rejected"), intake(3, "lost"), intake(4, "idle"),
                  intake(5, "rejected", EventTime=-1), result(6, ResultId="NA")])
    assert [rows[f"intake:{i}"]["visits"] for i in (0, 1, 2, 3, 5, 6)] == [[], [A], [], [], [], [A]]
    assert "intake:4" not in rows and not any(k.startswith("result") for k in rows)
    assert (rows["intake:1"]["eventTime"], rows["intake:1"]["resultId"], rows["intake:1"]["sequenceNumber"], rows["intake:5"]["eventTime"]) == (T + 5000, "R-9", "7", None)
    assert (rows["intake:3"]["entry"], rows["intake:3"]["intakeReason"], rows["intake:6"]["entry"]) == ("lost", "queue-overflow", "result-without-id")


def gaps(numbers, *more):
    values = [result(i, T + t, ResultId=f"R-{i}", SequenceNumber=n) for i, (t, n) in enumerate(numbers)]
    return [(g["from"], g["to"]) for g in shown([*values, *more])["coverage:"]["sequenceGaps"]]


def test_a_hole_in_the_sequence_numbers_is_a_hint_and_late_or_restarted_numbers_make_none():
    assert gaps([(1, "41"), (2, "42"), (3, "46")]) == [("43", "45")]
    assert gaps([(1, "41"), (3, "43"), (2, "42")]) == [], "42 only came late"
    assert gaps([(1, "41"), (2, "43")], intake(9, "rejected", SequenceNumber="42")) == [], "the rejected one had the number"
    assert gaps([(1, "41"), (2, "45")], intake(9, "rejected", SequenceNumber="43")) == [("42", "42"), ("44", "44")]
    assert gaps([(1, "18446744073709551615"), (2, "0"), (3, "1")]) == [], "the counter wrapped"
    assert gaps([(1, "9007199254740993"), (2, "9007199254740995")]) == [("9007199254740994", "9007199254740994")]
    assert gaps([(1, "1"), (2, "x"), (3, "007"), (4, "2")]) == [], "only a decimal number counts"


def test_an_expired_open_visit_takes_no_result_once_the_next_vehicle_is_there():
    d = driver()
    d.input(OCCUPANCY, arrival("A", T, U1))
    nxt = T + 30 * 24 * 3600 * 1000
    d.cut(nxt - 1)
    d.input(OCCUPANCY, arrival("B", nxt, U2))
    d.input(MESSAGES, result(0, nxt + 60_000))
    d.cut(nxt)
    assert verdict(table(d)["result:R-1"]) == ("one-result", "unattributed", "vehicle-mismatch", None)


def done(t):
    """When a record of ``t`` can no longer meet a visit that changes: tolE + H + L later."""
    return t + 45_000 + H + L


def test_an_expired_visit_still_takes_a_result_within_the_horizon_and_none_after_it():
    d = driver()
    d.input(OCCUPANCY, arrival("A", T, U1))
    d.input(OCCUPANCY, departure("Ad", END, U1, S1, "A"))
    d.cut(done(T + 5000) - 1)
    d.input(MESSAGES, result(0))
    d.cut(done(T + 5000))
    d.input(MESSAGES, result(1, ResultId="R-2"))
    d.cut(done(T + 5000))
    rows = table(d)
    assert verdict(rows["result:R-1"]) == ("one-result", "attributed", None, A)
    assert "result:R-2" not in rows and rows["intake:1"]["conclusion"] == "late"


def test_an_arrival_after_the_horizon_does_not_reach_a_result_that_is_settled():
    d = driver()
    d.input(MESSAGES, result(0))
    d.cut(done(T + 5000))
    before = table(d)
    d.input(OCCUPANCY, arrival("A", T, U1))
    d.cut(done(T + 5000))
    assert table(d) == before and verdict(before["result:R-1"])[2] == "no-visit"


def test_the_records_of_one_result_settle_together():
    d = driver()
    d.input(MESSAGES, result(0, IsPartial=True, Torque=10.0))
    d.input(MESSAGES, result(1, T + 5000 + H))
    d.cut(done(T + 5000))
    d.input(MESSAGES, result(2, T + 5000 + H, IsPartial=True, Torque=20.0))
    d.cut(done(T + 5000 + H))
    assert len(table(d)["result:R-1"]["contents"]) == 3, "the final one was within its horizon, so the row was still open"
    d.input(MESSAGES, result(3, T + 5000 + 2 * H, IsPartial=True, Torque=30.0))
    d.cut(done(T + 5000 + H))
    assert len(table(d)["result:R-1"]["contents"]) == 3 and table(d)["intake:3"]["conclusion"] == "late"


def test_the_number_of_a_result_that_left_is_no_hole():
    d = driver()
    for v in (result(0, T, IsPartial=True, SequenceNumber="10"), result(1, T + 2000, ResultId="R-2", SequenceNumber="11"), result(2, T + 5000, SequenceNumber="13")):
        d.input(MESSAGES, v)
    d.cut(done(T + 2000))
    assert table(d)["coverage:"]["sequenceGaps"] == [{"from": "12", "to": "12"}]
    d.input(MESSAGES, result(3, T, ResultId="R-3", SequenceNumber="12"))
    d.cut(done(T + 2000))
    assert table(d)["coverage:"]["sequenceGaps"] == []


@pytest.mark.parametrize("event, named", [(0, True), (305_000, True), (305_001, False)])
def test_a_rejected_result_waits_for_the_visits_of_its_event_time(event, named):
    at = T + 3_600_000
    d = driver()
    d.input(OCCUPANCY, arrival("A", at, U1))
    d.input(OCCUPANCY, departure("Ad", at + 260_000, U1, S1, "A"))
    d.input(MESSAGES, intake(0, "rejected", EventTime=at + event))
    d.cut(done(T + 9999))
    assert table(d)["intake:0"]["visits"] == ([A] if named else [])
    d.input(OCCUPANCY, declared(arrival("A", at, U1), "urn:epcglobal:cbv:er:did_not_occur", at + 6000))
    d.cut(done(T + 9999))
    assert table(d)["intake:0"]["visits"] == []


def test_a_record_of_a_visit_still_online_is_kept_and_its_copy_is_not_late():
    d = driver()
    d.input(OCCUPANCY, arrival("A", T, U1))
    d.input(OCCUPANCY, departure("Ad", T + H, U1, S1, "A"))
    d.input(MESSAGES, result(0))
    d.cut(done(T + 5000))
    before = table(d)
    d.input(MESSAGES, result(0))
    d.cut(T + 2 * H + L - 1)
    assert table(d) == before
    d.input(MESSAGES, result(1, T + 2 * H))
    d.cut(T + 2 * H + L)
    assert len(table(d)["result:R-1"]["contents"][0]["records"]) == 2, "the visit held the first one, so the result was still open"


@pytest.mark.parametrize("told", [T + H, "abc"])
def test_a_record_not_understood_has_no_event_time_and_a_rejected_one_is_late_by_the_later_time(told):
    d = driver()
    d.cut(done(T + 9999))
    odd = intake(0, "rejected", EventTime=T)
    for m in odd["members"]:
        if m["metric"] == "Intake/Entry":
            m["value"] = "not-in-this-version"
        if m["metric"] == "Intake/EventTime":
            m["value"], m["type"] = told, "String" if isinstance(told, str) else "Int64"
    for v in (odd, intake(1, "rejected", EventTime=T + 9999), intake(2, "rejected", EventTime=T + 10_000)):
        d.input(MESSAGES, v)
    d.cut(done(T + 9999))
    (stream,) = table(d)["coverage:"]["streams"]
    assert stream["late"] == [{"from": 0, "to": 1}] and stream["notUnderstood"] == []
    assert table(d)["intake:2"]["conclusion"] == "reported"


def test_merged_cuts_are_one_moment_read_in_contract_order():
    def through(closing):
        d = driver()
        d.cut(done(T + 5000))
        for i, v in enumerate((result(7, ResultId="R-A"), result(7, ResultId="R-B"))):
            d.input(MESSAGES, {**v, "seq": 9 - i})      # the later one comes first in contract order
            d.cut(done(T + 5000))
        r = d.stage.evaluate(d.delivered, lambda c, s: d.cuts[c][s]["admissionW"], {s: v["W1"] for s, v in d.cuts[-1].items()}, closing=closing)
        (row,) = [b for k, b in r.joining_results.items() if json.loads(k)["kind"] == "intake"]
        return row["resultId"]
    assert through(lambda c, s: c) == "R-A"
    assert through(lambda c, s: 2 if c == 1 else c) == "R-B"


def test_a_late_record_changes_no_row_and_is_reported():
    d = driver()
    d.input(MESSAGES, result(0))
    d.input(MESSAGES, result(3, ResultId="R-3"))
    w = done(T + 10_000)
    d.cut(w)
    kept = table(d)["result:R-1"]
    for v in (result(1, w, Torque=130.0), result(0, w, ResultId="R-9"), result(2, ResultId="R-2"), intake(4, "idle"), result(5, w, ResultId="R-5")):
        d.input(MESSAGES, v)
    d.cut(w)
    rows = table(d)
    assert rows["result:R-1"] == kept and "result:R-5" in rows and not {"result:R-2", "result:R-9", "intake:4"} & set(rows)
    assert [(rows[f"intake:{i}"]["conclusion"], rows[f"intake:{i}"]["entry"]) for i in (0, 1, 2)] == [("late", "result")] * 3
    assert (rows["intake:2"]["resultId"], rows["intake:2"]["eventTime"], rows["intake:2"]["visits"]) == ("R-2", T + 5000, [])
    (stream,) = rows["coverage:"]["streams"]
    assert stream["late"] == [{"from": 0, "to": 2}, {"from": 4, "to": 4}] and stream["missing"] == [] and stream["highest"] == 5


def test_no_row_ever_says_that_every_result_arrived():
    rows = shown([intake(0, "opened"), result(1)])
    assert set(rows["coverage:"]) == {"streams", "sequenceGaps"} and set(rows["coverage:"]["streams"][0]) == {"sampleStream", "highest", "missing", "conflicts", "notUnderstood", "late"}


def test_a_record_the_station_has_not_applied_is_judged_at_the_door_only():
    d = driver()
    d.input(MESSAGES, result(0))
    d.cut(T)
    r = d.stage.evaluate(d.delivered, lambda c, s: None, {s: T for s in d.rs.stations}, lambda x: True)
    assert [x.reason for x in r.dispositions] == ["outside-sample-rules"] and r.joining_results == {}
