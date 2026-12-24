"""Rule sheet S12 (sample numbers of Q-wire v2) and P4 (the witnessed start). The twin of the core's SampleNumbersTest."""
from __future__ import annotations

import pytest

from forseti_oracle.inputs import MESSAGES, OCCUPANCY, SESSIONS
from forseti_oracle.stage1 import evidence_of, minus

from .driver import (BIRTH, EDGE, L, NR1, S1, SCAN, T, Driver, PlcDriver, arrival, departure, member)

U1 = "UNIT0000000000001"
OUT, BACK = T + 20_000, T + 40_000      # the outage: read, not delivered live
END = T + 60_000


class Run:
    """One visit [T, END) of station1 under a numbered edge; every poll is one number of each device's stream."""

    def __init__(self, plc=False):
        self.plc = plc
        self.d = PlcDriver() if plc else Driver()
        self.birth, self.bd, self.seq = BIRTH, 0, 1
        if not plc:
            self.d.input(OCCUPANCY, arrival("A", T, U1))
            self.d.input(OCCUPANCY, departure("Ad", END, U1, S1, "A"))

    def poll(self, t, stream="s1", number=None, ts="same", numbered=True, devices=None, running=True):
        self.seq += 1
        for dev, ms in SCAN.items():
            if (devices and dev not in devices) or (self.plc and dev not in (S1, NR1)):
                continue
            ms = [(k, running if k == "Running" and dev == S1 else v) for k, v in ms]
            if self.plc:
                ms += [("UnitId", U1), ("VisitId", "V1" if t >= T else "V0"), ("VisitPresent", T <= t < END)]
            m = self.d.message(dev, t, [member(k, v, 0, t if ts == "same" else ts) for k, v in ms], seq=self.seq % 256)
            m.update(birthPublishTs=self.birth, bdSeq=self.bd, publishTs=self.birth + self.seq)
            if numbered:
                m.update(sampleStream=stream, sampleSeq=(t - T) // 1000 + 100 if number is None else number)
            self.d.input(MESSAGES, m)

    def polls(self, lo, hi, **kw):
        for t in range(lo, hi, 1000):
            self.poll(t, **kw)

    def session(self, kind, at, payload):
        for dev in SCAN:
            self.d.input(SESSIONS, {"edge": EDGE, "device": dev, "birthPublishTs": self.birth, "bdSeq": self.bd, "kind": kind,
                                    "atSeq": at, "payload": payload})

    def outage(self):
        self.session("session-down", self.seq % 256, {"from": OUT - 1000, "to": None})
        self.birth, self.bd, self.seq = BACK, self.bd + 1, 1
        self.session("session-up", 1, {"at": BACK, "rebirth": False})

    def result(self):
        self.d.cut(END + L)
        return self.d.plc_work("V1") if self.plc else self.d.work("A")


def with_outage(plc=False, replay=lambda r: r.polls(OUT, BACK), after=None, **live):
    r = Run(plc)
    r.polls(T - 5000, OUT, **live)
    r.outage()
    (after or (lambda r: r.polls(BACK, END + 5000, **live)))(r)
    replay(r)
    return r


@pytest.mark.parametrize("plc", [False, True])
def test_a_replayed_outage_leaves_the_verdict_of_no_outage(plc):
    whole = Run(plc)
    whole.polls(T - 5000, END + 5000)
    expected = whole.result()
    assert expected["status"] == "complete"
    got = with_outage(plc).result()
    assert got["status"] == "complete" and got["insufficiencyReasons"] == [] and got["coverage"] == expected["coverage"]
    assert got["members"] == expected["members"]


@pytest.mark.parametrize("plc", [False, True])
def test_a_sample_missing_from_the_replay_stays_a_gap(plc):
    def replay(r):
        r.polls(OUT, OUT + 7000)
        r.polls(OUT + 8000, BACK)
    w = with_outage(plc, replay).result()
    assert w["status"] == "insufficient" and "session-gap" in w["insufficiencyReasons"]


def test_without_numbers_a_replay_proves_nothing():
    w = with_outage(replay=lambda r: r.polls(OUT, BACK, numbered=False), numbered=False).result()
    assert w["status"] == "insufficient" and "session-gap" in w["insufficiencyReasons"]


def test_a_missing_number_is_a_gap_without_any_session_event():
    r = Run()
    r.polls(T - 5000, T + 30_000)
    r.poll(T + 30_500, number=131)                      # number 130 was read between them and never came
    r.polls(T + 31_000, END, stream="s1", numbered=False)
    w = r.result()
    assert "session-gap" in w["insufficiencyReasons"]


def test_a_number_delivered_with_two_times_proves_nothing():
    r = with_outage()
    r.poll(OUT + 5500, number=(OUT - T) // 1000 + 105)
    assert "session-gap" in r.result()["insufficiencyReasons"]


def test_a_number_whose_every_sample_is_in_conflict_proves_nothing():
    r = with_outage()
    r.poll(OUT + 5000, running=False)                   # station1 carries Running alone; the tools' repeats are equal
    assert "session-gap" in r.result()["insufficiencyReasons"]


def test_the_time_between_two_streams_is_lost():
    r = with_outage(replay=lambda r: None, after=lambda r: [r.poll(t, stream="s2", number=(t - BACK) // 1000) for t in range(BACK, END + 5000, 1000)])
    assert "session-gap" in r.result()["insufficiencyReasons"]


def test_a_message_without_a_source_time_still_delivers_its_number():
    def replay(r):
        r.polls(OUT, OUT + 7000)
        r.poll(OUT + 7000, ts=None)
        r.polls(OUT + 8000, BACK)
    w = with_outage(replay=replay).result()
    assert "session-gap" not in w["insufficiencyReasons"]


def test_a_source_time_that_jumps_is_not_proved():
    ev = evidence_of({("s", 1): {0}, ("s", 2): {60_000}, ("s", 3): {61_000}}, 1, 1000)
    assert ev.delivered == [(60_000, 61_001)] and ev.lost == []


def test_evidence_of_one_device():
    ev = evidence_of({("a", 1): {1000}, ("a", 2): {None}, ("a", 3): {3000}, ("a", 5): {5000}, ("b", 1): {9000}, ("a", 6): {6000, 6500}}, 1, 1000)
    assert ev.delivered == [(1000, 3001)] and ev.lost == [(3001, 5000), (5001, 9000)]
    assert ev.unbroken(("a", 1), ("a", 3)) and not ev.unbroken(("a", 3), ("a", 5)) and not ev.unbroken(("a", 5), ("a", 6))
    assert not ev.unbroken(("a", 1), ("b", 1))
    assert minus((0, 10_000), ev.delivered) == [(0, 1000), (3001, 10_000)]


def test_the_late_number_completes_the_verdict_in_a_later_cut():
    r = with_outage(replay=lambda r: r.polls(OUT, BACK - 1000))
    r.d.cut(END + 5000)
    assert "session-gap" in r.d.work("A")["insufficiencyReasons"]
    r.poll(BACK - 1000)
    assert r.result()["status"] == "complete"


@pytest.mark.parametrize("same_cut", [True, False])
def test_a_definition_change_takes_the_numbers_of_its_session_back(same_cut):
    r = with_outage(replay=lambda r: (r.polls(OUT, OUT + 7000), r.polls(OUT + 8000, BACK)))       # 127 is missing
    r.birth, r.bd, r.seq = BACK + 500, r.bd + 1, 1
    r.poll(OUT + 7000, ts=None)                         # it came without a time, in a session of its own
    if not same_cut:
        r.d.cut(END + 5000)
        assert "session-gap" not in r.d.work("A")["insufficiencyReasons"]
    r.session("definition-changed", 1, {"definitionSha256": "0" * 64})
    assert "session-gap" in r.result()["insufficiencyReasons"]


def test_a_message_that_came_with_two_numbers_proves_neither():
    r = with_outage()
    r.seq -= 1                                          # the last message again, under another number
    r.poll(BACK - 1000, number=900)
    assert "session-gap" in r.result()["insufficiencyReasons"]


# --- P4 -----------------------------------------------------------------------------------------------------------------------------


def unwitnessed(w):
    return "unwitnessed-visit-start" in w["insufficiencyReasons"]


def test_a_visit_already_present_at_the_first_observation_is_unwitnessed():
    r = Run(plc=True)
    r.polls(T, END + 5000, numbered=False)
    w = r.result()
    assert w["status"] == "insufficient" and w["insufficiencyReasons"] == ["unwitnessed-visit-start"]


@pytest.mark.parametrize("before,ok", [(1000, True), (4000, True), (4001, False)])
def test_the_witness_is_at_most_the_tolerated_silence_old(before, ok):
    r = Run(plc=True)
    r.poll(T - before, numbered=False)
    r.polls(T, END + 5000, numbered=False)
    assert unwitnessed(r.result()) is not ok


def test_a_number_missing_between_the_witness_and_the_start_unwitnesses_it():
    r = Run(plc=True)
    r.poll(T - 1000, number=98)                         # 99 was read in between and may already have shown the visit
    r.polls(T, END + 5000)
    assert unwitnessed(r.result())


def test_a_start_inside_an_outage_is_witnessed_once_the_replay_shows_it():
    for replayed in (False, True):
        r = Run(plc=True)
        r.polls(T - 10_000, T - 5000)
        r.polls(T + 5000, END + 5000)
        if replayed:
            r.polls(T - 5000, T + 5000)
        w = r.result()
        assert unwitnessed(w) is not replayed
        assert w["interval"]["enter"] == (T if replayed else T + 5000)
