"""Stage 1 of the oracle: dispositions, visits, sample rows and work record bodies of one cut, recomputed from scratch.

Written from the spec text (Input events 231-298, Output rows 337-372, the ledgers 443-461, Correction semantics 497-521) and the
plan's rule sheet S1-S11, P1-P3, never from forseti-core. The evaluation of a cut takes every input delivered through that cut, each
tagged with the cut it was delivered in, and the per-station ``admissionW`` and ``W1`` the cut log records:

* ``classify``: S1-S3 as one sweep in delivery order (cut by cut, the contract order inside a cut). Occupancy needs the order, because
  admission (``onlineExpiresAt``) and ``late-after-settlement`` look at the visit as it stood when the input was admitted; everything
  else is a function of the delivered set.
* ``visits_of``: the visit claims of a read point (S4), their retraction, overlap (S7) and ``attributionEnd``.
* ``sessions_of``: gap, down and unknown intervals of a device (S8).
* ``attribute``: S9 as one sweep over the samples sorted by ``sourceTs`` against the visits sorted by window start.
* ``coverage``: S6 for one visit; ``work_record_body`` and ``sample_row_body`` assemble the bodies (S5 status precedence).
* ``evidence_of``, ``apply_evidence``: S12, what the sample numbers of a device prove delivered or lost.
* ``plc_visits_of``: P1-P4.
"""
from __future__ import annotations

import bisect
import math
from dataclasses import dataclass, field

from forseti_oracle import canon, inputs, joining
from forseti_oracle.inputs import MESSAGES, OCCUPANCY, SESSIONS
from forseti_oracle.rules import ACTIVITY, IDENTITY_PRESENT, IDENTITY_UNIT, IDENTITY_VISIT, MEASUREMENT, RuleSet, station_of

WORK_RECORDS, SAMPLES, JOINING_RESULTS = "forseti.work-records", "forseti.samples", "forseti.joining-results"
KIND_RANK = {SESSIONS: 0, OCCUPANCY: 1, MESSAGES: 2}
INF = math.inf


def key_text(key) -> str:
    return canon.canonical_bytes(key).decode("utf-8")


# --- cross-cut memos -----------------------------------------------------------------------------------------------------------


class NoMemo(dict):
    """A memo that keeps nothing (``--no-memo``): every lookup misses and every store is dropped, so each value is computed again
    wherever it is used."""

    def __setitem__(self, key, value) -> None:
        pass

    def get(self, key, default=None):
        return default


MEMO = True   # False under --no-memo: every memo created from then on is a NoMemo


def new_memo() -> dict:
    """A memo kept across the evaluated cuts (on a delivery, or on a Stage2), or a NoMemo when the memos are disabled."""
    return {} if MEMO else NoMemo()


# --- deliveries ---------------------------------------------------------------------------------------------------------------


@dataclass
class Delivery:
    """One delivered input record: its origin, the cut it was delivered in (index into the cut history) and its read view."""
    topic: str
    partition: int
    offset: int
    cut: int
    raw: bytes
    read: inputs.Read
    # values that are functions of this delivered record alone (its contract key, the canonical text of its identities, the
    # canonical bytes of its observations), computed once per run instead of once per evaluated cut; never compared
    memo: dict = field(default_factory=new_memo, repr=False, compare=False)

    @property
    def origin(self) -> dict:
        return {"topic": self.topic, "partition": self.partition, "offset": self.offset}


def make_delivery(topic: str, partition: int, offset: int, cut: int, raw: bytes) -> Delivery:
    return Delivery(topic, partition, offset, cut, raw, inputs.read(topic, raw))


def session_time(s: inputs.Session):
    p = s.payload or {}
    if s.kind == "seq-gap":
        return p.get("to")
    if s.kind == "session-up":
        return p.get("at")
    if s.kind == "session-down":
        return p.get("from")
    if s.kind == "definition-changed":
        return s.birthPublishTs
    return p.get("detectedEventTime")


def event_time(d: Delivery):
    v = d.read.parsed
    if v is None:
        return None
    if d.topic == MESSAGES:
        return inputs.telemetry_time(v)
    if d.topic == SESSIONS:
        return session_time(v)
    if d.topic == OCCUPANCY:
        return v.eventTime
    return None


def identity_of(d: Delivery) -> dict | None:
    v = d.read.parsed
    if v is None:
        return None
    if d.topic == MESSAGES:
        return inputs.message_id(v)
    if d.topic == SESSIONS:
        return inputs.session_event_id(v)
    if d.topic == OCCUPANCY:
        return inputs.occupancy_id(v)
    return inputs.incident_id(v)


def contract_key(d: Delivery):
    """(cut, eventTime, kindRank, identity bytes, payloadDigest): delivery order across cuts, contract order inside a cut (spec 500).
    An input without event time sorts first; an unparsed record sorts by its origin."""
    k = d.memo.get("contract")
    if k is None:
        k = d.memo["contract"] = _contract_key(d)
    return k


def _contract_key(d: Delivery):
    et = event_time(d)
    ident = identity_of(d)
    ib = canon.canonical_bytes(ident) if ident is not None else canon.canonical_bytes(d.origin)
    return (d.cut, -1 if et is None else et, KIND_RANK.get(d.topic, 3), ib, d.read.payload_digest)


# --- dispositions -------------------------------------------------------------------------------------------------------------


@dataclass
class Disposition:
    delivery: Delivery
    input_kind: str
    identity: dict
    part: str
    disposition: str
    reason: str
    refs: dict = field(default_factory=dict)

    @property
    def key(self) -> str:
        # the identity of a disposition is a function of its delivery, input kind and part (every construction below), so its
        # canonical text is kept on the delivery
        memo, mk = self.delivery.memo, ("key", self.input_kind, self.part)
        k = memo.get(mk)
        if k is None:
            k = memo[mk] = key_text({"inputKind": self.input_kind, "identity": self.identity, "part": self.part})
        return k


def _refs(d: Delivery, check: str | None = None) -> dict:
    r = {}
    if d.read.digest_rule == "raw-bytes":
        r["digestRule"] = "raw-bytes"
    if check is not None:
        r["check"] = check
    return r


def dispositions_by_identity(ds: list[Disposition]) -> dict:
    """``{identity JSON -> {disposition, reason, deliveries}}``: the judgement of the identity is its first delivery that is not a
    redelivery (which delivery is the duplicate depends on arrival order and is not compared, spec 452); ``deliveries`` lists every
    delivery's ``[disposition, reason]`` sorted."""
    groups: dict[str, list[Disposition]] = {}
    for d in ds:
        groups.setdefault(d.key, []).append(d)
    out = {}
    for k in sorted(groups):
        g = groups[k]
        if len(g) == 1:   # the common case, the same entry as below without the scans
            d = g[0]
            entry = {"disposition": d.disposition, "reason": d.reason, "deliveries": [[d.disposition, d.reason]]}
            if d.refs:
                entry["refs"] = dict(d.refs)
            out[k] = entry
            continue
        main = next((d for d in g if (d.disposition, d.reason) != ("duplicate", "identical-redelivery")), g[0])
        entry = {"disposition": main.disposition, "reason": main.reason,
                 "deliveries": sorted([d.disposition, d.reason] for d in g)}
        if main.refs:
            entry["refs"] = dict(main.refs)
        out[k] = entry
    return out


# --- occupancy claims (S2-S4) ------------------------------------------------------------------------------------------------


def _business(value: dict) -> bytes:
    return canon.canonical_bytes({k: v for k, v in value.items() if k not in ("recordTime", "errorDeclaration", "bridgeReceivedAt")})


@dataclass
class OccDelivery:
    disposition: Disposition
    occ: inputs.Occupancy
    content: bytes
    declaration: bytes | None


@dataclass
class OccIdentity:
    source: str
    event_id: str
    stored: list = field(default_factory=list)      # OccDelivery, admitted and judged
    conflict: bool = False                           # content conflict (identity-conflict)
    correction_conflict: bool = False                # two different declarations

    def originals(self):
        """The stored business variants; with a content conflict the order-independent representative is the smallest by bytes."""
        return sorted(self.stored, key=lambda s: s.content)

    @property
    def occ(self) -> inputs.Occupancy:
        return self.originals()[0].occ

    def declaration(self) -> dict | None:
        """The applied declaration: present on a stored delivery and not in a correction conflict."""
        if self.correction_conflict:
            return None
        for s in self.stored:
            if s.declaration is not None:
                return s.occ.errorDeclaration
        return None


@dataclass
class Visit:
    """A visit claim of either mode, with everything the bodies need."""
    ref: dict
    station: str
    unit_id: str
    visit_seq: object
    enter: int
    leave: int | None = None
    attribution_end: int | None = None
    retraction: dict | None = None
    reasons: set = field(default_factory=set)
    valid_arrival: bool = True
    overlap: bool = False
    # plc-stamped: per equipment [start, end) (end None while open; bound by the change snapshot when missing-visit-close)
    per_equipment: dict = field(default_factory=dict)
    fixed: tuple | None = None      # (onlineExpiresAt, last cut read) of an expired plc-stamped visit
    then: dict | None = None        # an expired visit's sessions by device as they were known when it expired, if more came later

    def takes(self, s) -> bool:
        """Whether the sample was delivered while the visit was online (spec 536)."""
        return self.fixed is None or s.cut <= self.fixed[1] or s.admission is None or s.admission < self.fixed[0]

    @property
    def closed(self) -> bool:
        return self.leave is not None

    def window(self, tol_e: int, tol_l: int) -> tuple[int, float]:
        if self.leave is not None:
            return self.enter - tol_e, self.leave + tol_l
        return self.enter - tol_e, (self.attribution_end if self.attribution_end is not None else INF)

    def actual(self) -> tuple[int, float]:
        if self.leave is not None:
            return self.enter, self.leave
        return self.enter, (self.attribution_end if self.attribution_end is not None else INF)


def visits_of(station: str, idents: dict, profile: dict, w1, expired: dict | None = None) -> list[Visit]:
    """S4, S5 (retraction part), S7 and ``attributionEnd`` for one read point, from the stored occupancy identities of that station.
    ``expired``: visit key -> the retraction an expired visit had then, which no later input changes (S3)."""
    enter_step, leave_step = profile["enter"]["bizStep"], profile["leave"]["bizStep"]
    visits: dict[tuple, Visit] = {}
    for (source, eid), ident in idents.items():
        if not ident.stored:
            continue
        o = ident.occ
        if o.bizStep != enter_step:
            continue
        v = Visit({"mode": "occupancy-join", "source": source, "arrivalEventId": eid}, station, o.unitId, o.visitSeq, o.eventTime)
        decl = ident.declaration()
        if decl is not None:
            v.retraction = {"reason": "error-declaration", "errorReason": decl.get("reason")}
        elif ident.conflict:
            v.retraction = {"reason": "input-conflict", "errorReason": None}
        if ident.correction_conflict:
            v.reasons.add("correction-conflict")
        v.valid_arrival = decl is None and not ident.conflict and not ident.correction_conflict
        visits[(source, eid)] = v
    claims: dict[tuple, list] = {}
    for (source, eid), ident in idents.items():
        if not ident.stored:
            continue
        o = ident.occ
        if o.bizStep != leave_step or o.arrivalEventId is None:
            continue
        target = (source, o.arrivalEventId)
        if target not in visits:
            continue   # pending leave claim: waits for its arrival
        v = visits[target]
        if ident.conflict:
            # a departure re-sent with different content: input conflict, its leave claim withdrawn (spec 298)
            if v.retraction is None:
                v.retraction = {"reason": "input-conflict", "errorReason": None}
            continue
        if ident.correction_conflict:
            v.reasons.add("correction-conflict")
        if ident.declaration() is not None:
            continue   # an error declaration on a departure cancels that leave claim
        claims.setdefault(target, []).append((eid, o.eventTime))
    for target, cs in claims.items():
        leaves = {t for _, t in cs}
        if len(leaves) == 1:
            visits[target].leave = leaves.pop()
        else:
            visits[target].reasons.add("correction-conflict")
    out = sorted(visits.values(), key=lambda v: (v.enter, key_text(v.ref)))
    # S7: a decided overlap between two visits with valid arrival and valid leave, by actual [enter, leave)
    closed = [v for v in out if v.valid_arrival and v.leave is not None and v.retraction is None]
    for i, a in enumerate(closed):
        for b in closed[i + 1:]:
            if a.enter < b.leave and b.enter < a.leave:
                for x in (a, b):
                    x.overlap = True
    for v in out:
        if getattr(v, "overlap", False) and v.retraction is None:
            v.retraction = {"reason": "overlap", "errorReason": None}
        if expired and key_text(v.ref) in expired:
            v.retraction = expired[key_text(v.ref)]
    # attributionEnd of an open visit: the enter of the earliest later non-retracted arrival at the read point
    for v in out:
        if v.leave is None:
            later = [x.enter for x in out if x.retraction is None and x.enter > v.enter]
            v.attribution_end = min(later) if later else None
    return out


# --- sessions (S8) ------------------------------------------------------------------------------------------------------------


@dataclass
class DeviceSessions:
    gaps: list = field(default_factory=list)       # seq-gap [min(from, to), max(from, to) + 1) and session-down intervals
    down: list = field(default_factory=list)       # [from, to) session-down intervals
    unknown: list = field(default_factory=list)    # [from, to) session-ambiguous intervals
    definition_changed: set = field(default_factory=set)   # (edge, birthPublishTs, bdSeq)


def _session_identity(e) -> tuple:
    return (e.edge, e.device, e.birthPublishTs, e.bdSeq)


def sessions_of(events: list, last_obs_before, w1) -> DeviceSessions:
    """``events``: the session events of one device that count: the accepted ones, and each content of a ``seq-gap`` or ``session-down`` identity in conflict. ``last_obs_before(t)`` gives the device's last valid observation time
    before ``t`` (None when there is none). A session-down or unknown interval ends at the ``at`` of the first session-up of a different
    session identity (edge, device, birthPublishTs, bdSeq) with ``at >= max(from, birthPublishTs)``, whatever ``w1``; it ends at ``w1``
    only while there is none. A seq-gap covers ``[min(from, to), max(from, to) + 1)``. A session-down or unknown interval whose end is
    not after its start is empty and dropped."""
    ds = DeviceSessions()
    ups = sorted(((p.get("at"), _session_identity(e)) for e in events if e.kind == "session-up" for p in [e.payload or {}]
                  if p.get("at") is not None), key=lambda u: u[0])

    def next_up(t, own, birth):
        # residual: a no-telemetry session and its successor born in the same millisecond with the same bdSeq share one identity, so
        # the interval stays open (fail-safe)
        lo = t if birth is None else max(t, birth)
        for at, ident in ups:
            if at >= lo and ident != own:
                return at
        return w1 if w1 is not None else INF

    for e in events:
        p = e.payload or {}
        if e.kind == "seq-gap" and p.get("from") is not None and p.get("to") is not None:
            # closed and reversal-normalised: every instant from the earlier to the later bound, never dropped (spec 273, 515)
            ds.gaps.append((min(p["from"], p["to"]), max(p["from"], p["to"]) + 1))
        elif e.kind == "session-down" and p.get("from") is not None:
            iv = (p["from"], next_up(p["from"], _session_identity(e), e.birthPublishTs))
            if iv[1] > iv[0]:
                ds.gaps.append(iv)
                ds.down.append(iv)
        elif e.kind == "session-ambiguous" and p.get("detectedEventTime") is not None:
            t = p["detectedEventTime"]
            start = last_obs_before(t)
            iv = (start if start is not None else t, next_up(t, _session_identity(e), e.birthPublishTs))
            if iv[1] > iv[0]:
                ds.unknown.append(iv)
        elif e.kind == "definition-changed":
            ds.definition_changed.add((e.edge, e.birthPublishTs, e.bdSeq))
    return ds


# --- sample numbers (S12) -----------------------------------------------------------------------------------------------------


@dataclass
class Evidence:
    """What the sample numbers of one device prove. ``numbers``: (stream, seq) -> its time, None for a message without any source time;
    a number claimed with two different times is void and absent here."""
    numbers: dict = field(default_factory=dict)
    delivered: list = field(default_factory=list)   # disjoint sorted [a, b): no sample read in it is missing
    lost: list = field(default_factory=list)        # [a, b): between two delivered samples, at least one is missing or unprovable

    def unbroken(self, a: tuple, b: tuple) -> bool:
        """Whether every number from a to b (same stream, a before b) was delivered."""
        return a[0] == b[0] and a[1] < b[1] and all((a[0], q) in self.numbers for q in range(a[1], b[1] + 1))


def evidence_of(claims: dict, max_missing: int, period: int) -> Evidence:
    """``claims``: (stream, seq) -> the set of times the admitted messages of that number carry (None: no source time)."""
    ev = Evidence({n: next(iter(ts)) for n, ts in claims.items() if len(ts) == 1})
    covers, spans = [], []
    for stream in sorted({s for s, _ in ev.numbers}):
        seqs = sorted(q for s, q in ev.numbers if s == stream)
        timed = [q for q in seqs if ev.numbers[(stream, q)] is not None]
        if not timed:
            continue
        rank = {q: i for i, q in enumerate(seqs)}
        for a, b in zip(timed, timed[1:]):
            ta, tb = ev.numbers[(stream, a)], ev.numbers[(stream, b)]
            if rank[b] - rank[a] != b - a:                       # a number between them is missing or void
                ev.lost.append((min(ta, tb) + 1, max(ta, tb)))
            elif 0 <= tb - ta <= (b - a + max_missing) * period:
                covers.append((ta, tb + 1))
        times = [ev.numbers[(stream, q)] for q in timed]
        spans.append((min(times), max(times)))
    spans.sort()
    ev.lost.extend((max(x[1] for x in spans[:i]) + 1, spans[i][0]) for i in range(1, len(spans)))   # after every stream before it
    ev.lost = sorted(x for x in ev.lost if x[0] < x[1])
    for a, b in sorted(covers):
        if ev.delivered and a <= ev.delivered[-1][1]:
            ev.delivered[-1] = (ev.delivered[-1][0], max(b, ev.delivered[-1][1]))
        else:
            ev.delivered.append((a, b))
    return ev


def minus(iv: tuple, holes: list) -> list:
    """``iv`` without the disjoint sorted ``holes``."""
    out, lo = [], iv[0]
    for a, b in holes:
        if b <= lo or a >= iv[1]:
            continue
        if a > lo:
            out.append((lo, a))
        lo = max(lo, b)
    if lo < iv[1]:
        out.append((lo, iv[1]))
    return out


def apply_evidence(ds: DeviceSessions, ev: Evidence) -> None:
    """Delivered time leaves the gap and down intervals, lost time joins the gaps; an unknown (session-ambiguous) interval stays."""
    ds.gaps = [r for iv in ds.gaps for r in minus(iv, ev.delivered)] + ev.lost
    ds.down = [r for iv in ds.down for r in minus(iv, ev.delivered)]


def _inside(t, intervals) -> bool:
    return any(a <= t < b for a, b in intervals)


def _overlaps(intervals, lo, hi) -> list:
    return [(a, b) for a, b in intervals if a < hi and b > lo and lo < hi]


def claims_of(numbered: list) -> dict:
    """The times each sample number was delivered with (S12) from what the messages said: a message that came with two numbers proves
    neither, and one time per message, its largest over its deliveries."""
    numbers: dict[str, set] = {}
    for _, k, number, _, _ in numbered:
        numbers.setdefault(k, set()).add(number)
    claims: dict[tuple, set] = {}
    timed: dict[tuple, int] = {}
    for _, k, number, ts, untimed in numbered:
        if len(numbers[k]) > 1:
            continue
        if untimed:
            claims.setdefault(number, set()).add(None)
        elif ts is not None:
            timed[(number, k)] = max(ts, timed.get((number, k), ts))
    for (number, _), ts in timed.items():
        claims.setdefault(number, set()).add(ts)
    return claims


# --- samples ------------------------------------------------------------------------------------------------------------------


def vkey(value):
    if isinstance(value, bool):
        return ("b", value)
    if isinstance(value, float):
        return ("n", value)
    return ("s", value)


def finite(value) -> bool:
    return not (isinstance(value, float) and (math.isnan(value) or math.isinf(value)))


def quality_class(code, uncertain_input: str) -> str:
    """``good``, ``bad`` (raw severity bits), ``uncertain-accepted`` or ``uncertain-rejected``."""
    if inputs.is_bad(code):
        return "bad"
    if inputs.is_uncertain(code):
        return "uncertain-accepted" if uncertain_input == "propagate" else "uncertain-rejected"
    return "good"


@dataclass
class Sample:
    sid: dict
    skey: str
    device: str
    member: inputs.Member
    message: inputs.Message
    mapping: object                 # rules.Member or None
    qclass: str
    conflict: bool = False          # measurement conflict
    cut: int = 0                    # the cut it was delivered in, and the admissionW of that cut
    admission: int | None = None
    row: dict | None = None
    candidate: object = None        # the quality-blind candidate Visit (or None)
    memo: dict = field(default_factory=new_memo, repr=False, compare=False)   # its delivery's memo

    @property
    def ts(self):
        return self.member.sourceTs

    @property
    def triple(self) -> tuple:
        return (self.device, self.member.metric, self.member.sourceTs)

    @property
    def mid(self) -> tuple:
        return (self.device, self.member.metric, self.member.sourceTs, vkey(self.member.value), self.member.uaStatusCode)

    def observation(self) -> dict:
        m = self.member
        return inputs.measurement_id(self.device, m.metric, m.sourceTs, m.value, m.uaStatusCode)

    def observation_bytes(self) -> bytes:
        mk = ("observation", self.member.metric)
        b = self.memo.get(mk)
        if b is None:
            b = self.memo[mk] = canon.canonical_bytes(self.observation())
        return b

    @property
    def accepted_quality(self) -> bool:
        return self.qclass in ("good", "uncertain-accepted")


# --- the evaluation of one cut -----------------------------------------------------------------------------------------------


@dataclass
class Result:
    work_records: dict              # key JSON -> body
    samples: dict                   # key JSON -> body
    dispositions: list              # Disposition
    visits: dict                    # station -> [Visit]
    quarantine: list                # Delivery of conflicting inputs
    sample_digests: dict = field(default_factory=dict)   # key JSON -> bodyDigest of the sample row (see row_digest)
    counted: dict = field(default_factory=dict)          # visit key JSON -> the samples its work record counts (plc-stamped: every one it took)
    joining_results: dict = field(default_factory=dict)  # key JSON -> body (S13)


class Stage1:
    def __init__(self, rs: RuleSet, definitions: dict, lenient: bool = False, joining_definitions: dict | None = None):
        self.rs = rs
        self.definitions = dict(definitions)
        self.rules_digest = rs.rules_digest(definitions)
        self.lenient = lenient
        a = rs.attribution
        t = a["temporal"]
        self.O, self.L, self.H = t["outOfOrdernessMs"], t["allowedLatenessMs"], t["horizonMs"]
        self.tolE, self.tolL = t["enterToleranceMs"], t["leaveToleranceMs"]
        self.P = a["coverage"]["expectedPeriodMs"]
        self.max_missing = a["coverage"]["maxMissingPeriods"]
        self.max_bad_share = a["quality"]["maxBadShare"]
        self.uncertain = a["quality"]["uncertainInput"]
        self.mode = a["identity"]["mode"]
        self.cross_check = a["identity"].get("crossCheck", "none")
        self.namespace = a["identity"].get("namespace")
        self.by_metric = {(m.equipment_path, m.metric): m for m in rs.members.values()}
        self.catalog = {m.equipment_path for m in rs.members.values()}
        self.joining = joining.definitions_of(joining_definitions, self.definitions, self.catalog, self.station_of)
        self.identity_entries = {e["equipmentPath"]: e for e in a["identity"].get("members", [])}
        self._expiries: dict = {}     # (station, first cut after an expiry) -> (what was delivered before it, Result); see _before

    # -- S1 ------------------------------------------------------------------------------------------------------------------

    def station_of(self, path: str):
        return station_of(self.rs.stations, path)

    def known_device(self, device: str) -> bool:
        """S1's catalog: the equipment the rule's members resolve to (under a station), with a pinned definition. The spec text
        names no catalog; a device without any rule member (nutrunner2 or station3 under the plc rule) is unknown-device."""
        return device in self.catalog and device in self.definitions

    def occupancy_check(self, o: inputs.Occupancy):
        """S1 for an occupancy event: (disposition, reason, check) of a rejection, None when it passes."""
        p = self.rs.occupancy
        if o.source not in p["sources"]:
            return ("rejected", "schema-invalid", "sources")
        if not self.rs.unit_id_matches(o.unitId):
            return ("rejected", "schema-invalid", "identity.pattern")
        if o.bizStep not in (p["enter"]["bizStep"], p["leave"]["bizStep"]):
            return ("rejected", "schema-invalid", "bizStep")
        if o.errorDeclaration is not None and o.errorDeclaration.get("reason") not in p["correction"]["reasons"]:
            return ("rejected", "schema-invalid", "correction.reasons")
        if o.readPoint not in self.rs.stations:
            return ("rejected", "unknown-readpoint", None)
        return None

    # -- the evaluation ------------------------------------------------------------------------------------------------------

    def evaluate(self, deliveries: list[Delivery], admission, w1: dict, unapplied=lambda d: False, only: str | None = None,
                 closing=lambda cut, station: cut) -> Result:
        """``admission(cut, station)``: the ``admissionW`` the cut log records for that station at that cut (None before the first
        progress); ``w1``: station -> the ``W1`` of the evaluated cut; ``unapplied(d)``: whether the station of a joining record, judged
        at the door already, has not applied it yet; ``only``: just that station's rows; ``closing(cut, station)``: the cut whose progress
        applied what that cut brought the station (a later one when it was merged)."""
        joined: dict[str, list] = {s: [] for s in self.rs.stations}
        order = sorted(deliveries, key=contract_key)
        disps: list[Disposition] = []
        quarantine: list[Delivery] = []
        occ: dict[str, dict] = {s: {} for s in self.rs.stations}
        sessions: dict[str, list] = {}
        session_seen: dict[bytes, list] = {}
        messages: list[tuple[Delivery, inputs.Message]] = []
        untimed: list[tuple[Delivery, inputs.Message]] = []       # numbered messages refused only for having no source time (S12)

        for d in order:
            r = d.read
            if d.topic == OCCUPANCY:
                self._occupancy(d, occ, admission, disps, quarantine)
            elif d.topic == SESSIONS:
                ident = identity_of(d)
                if r.rejected:
                    disps.append(Disposition(d, SESSIONS, ident or d.origin, "event", "rejected", "schema-invalid", _refs(d, r.check)))
                    continue
                s = r.parsed
                if s.device in self.joining:   # a clue about the transport of joining records, no gap in any sampling
                    disps.append(Disposition(d, SESSIONS, ident, "event", "accepted", "outside-sample-rules", _refs(d)))
                    continue
                if not self.known_device(s.device):
                    disps.append(Disposition(d, SESSIONS, ident, "event", "rejected", "unknown-device", _refs(d)))
                    continue
                kb = canon.canonical_bytes(ident)
                seen = session_seen.setdefault(kb, [])
                disp = Disposition(d, SESSIONS, ident, "event", "accepted", "accepted", _refs(d))
                if any(x.delivery.read.payload_digest != r.payload_digest for x in seen):
                    for x in seen + [disp]:
                        x.disposition, x.reason = "conflict", "identity-conflict"
                    quarantine.append(d)
                elif any(x.disposition == "conflict" for x in seen):
                    disp.disposition, disp.reason = "conflict", "identity-conflict"
                elif seen:
                    disp.disposition, disp.reason = "duplicate", "identical-redelivery"
                seen.append(disp)
                disps.append(disp)
            elif d.topic == MESSAGES:
                ident = identity_of(d)
                if r.rejected:
                    disps.append(Disposition(d, MESSAGES, ident or d.origin, "message", "rejected", "schema-invalid", _refs(d, r.check)))
                    continue
                m = r.parsed
                if m.record_kind is not None or m.device in self.joining:
                    disps.append(self._joining(d, m, ident))
                    if disps[-1].reason in ("outside-sample-rules", "not-understood") and not unapplied(d):
                        joined[self.station_of(m.device)].append((d, disps[-1].reason == "outside-sample-rules"))
                    continue
                if not self.known_device(m.device):
                    disps.append(Disposition(d, MESSAGES, ident, "message", "rejected", "unknown-device", _refs(d)))
                    continue
                if all(x.sourceTs is None for x in m.members):
                    disps.append(Disposition(d, MESSAGES, ident, "message", "rejected", "no-source-timestamp", _refs(d)))
                    if m.number is not None and m.definitionSha256 == self.definitions[m.device].get("sha256"):
                        untimed.append((d, m))
                    continue
                if m.definitionSha256 != self.definitions[m.device].get("sha256"):
                    disps.append(Disposition(d, MESSAGES, ident, "message", "rejected", "definition-mismatch", _refs(d)))
                    continue
                messages.append((d, m))
        session_devices = {d.read.parsed.device for d in order if d.topic == SESSIONS and not d.read.rejected}
        loss_seen: set[tuple] = set()
        for disp in disps:
            if disp.delivery.topic != SESSIONS:
                continue
            s = disp.delivery.read.parsed
            if disp.disposition == "conflict" and s.kind in ("seq-gap", "session-down"):
                # atSeq comes round again within a session, and two sessions born in one millisecond can share an identity:
                # two contents are two losses, and withdrawing them would hide both (S8)
                content = (canon.canonical_bytes(disp.identity), disp.delivery.read.payload_digest)
                if content in loss_seen:
                    continue
                loss_seen.add(content)
            elif disp.disposition != "accepted":
                continue
            sessions.setdefault(s.device, []).append((disp.delivery.cut, s))

        # samples: one per member of an accepted message; a definition-changed session rejects its messages
        changed = {(s.edge, s.device, s.birthPublishTs, s.bdSeq) for ss in sessions.values() for _, s in ss if s.kind == "definition-changed"}
        samples_by_station: dict[str, list[Sample]] = {s: [] for s in self.rs.stations}
        sample_seen: dict[str, list] = {}      # sampleId -> [(content, Disposition)]
        sample_of: dict[str, Sample] = {}
        station_by_device: dict[str, object] = {}
        for d, m in messages:
            if (m.edge, m.device, m.birthPublishTs, m.bdSeq) in changed:
                disps.append(Disposition(d, MESSAGES, inputs.message_id(m), "message", "rejected", "definition-mismatch", _refs(d)))
                continue
            station = station_by_device.get(m.device)
            if station is None:
                station = station_by_device[m.device] = self.station_of(m.device)
            aw = admission(d.cut, station)
            refs = _refs(d)   # the same for every member of the message (a refs dict is never changed in place)
            for metric, check, missing in m.rejected_members:
                r = _refs(d, check)
                if missing is not None:   # the refusal stays; the Q-wire v1 reason is recorded, known or not
                    r["missingReason"], r["missingReasonKnown"] = missing, missing in inputs.Q_WIRE_MISSING_REASONS
                disps.append(Disposition(d, MESSAGES, inputs.sample_id(m, metric), "member:" + metric, "rejected", "schema-invalid", r))
            newest = max(x.sourceTs for x in m.members if x.sourceTs is not None)
            for mem in m.members:
                sid = inputs.sample_id(m, mem.metric)
                skey = d.memo.get(("sample", mem.metric))
                if skey is None:
                    skey = d.memo[("sample", mem.metric)] = key_text(sid)
                # S3: a member without its own time is as old as its message
                admitted = aw is None or (newest if mem.sourceTs is None else mem.sourceTs) >= aw - self.H
                disp = Disposition(d, MESSAGES, sid, "member:" + mem.metric, "accepted", "accepted", refs)
                content = (vkey(mem.value), mem.uaStatusCode, mem.sourceTs, mem.serverTs)
                prior = sample_seen.get(skey)
                if prior is None:
                    prior = sample_seen[skey] = []
                    seen = prior   # empty
                else:
                    seen = [x for x in prior if x[1].disposition != "replay-required"]
                if not admitted:
                    disp.disposition, disp.reason = "replay-required", "beyond-horizon"
                elif any(c != content for c, _ in seen):
                    for _, x in seen:
                        x.disposition, x.reason = "conflict", "identity-conflict"
                    disp.disposition, disp.reason = "conflict", "identity-conflict"
                    quarantine.append(d)
                elif any(x.disposition == "conflict" for _, x in seen):
                    disp.disposition, disp.reason = "conflict", "identity-conflict"
                elif seen:
                    disp.disposition, disp.reason = "duplicate", "identical-redelivery"
                sample_seen[skey].append((content, disp))
                disps.append(disp)
                if admitted and skey not in sample_of:     # one beyond the horizon has a disposition and no row
                    smp = Sample(sid, skey, m.device, mem, m, self.by_metric.get((m.device, mem.metric)),
                                 quality_class(mem.uaStatusCode, self.uncertain), cut=d.cut, admission=aw, memo=d.memo)
                    sample_of[skey] = smp
                    samples_by_station[station].append(smp)
        # one delivery identity with two contents: no variant wins, so the sample is withdrawn and proves no measurement either (spec 235)
        withdrawn = {k for k, seen in sample_seen.items() if any(x.disposition == "conflict" for _, x in seen)}
        for k in withdrawn:
            sample_of[k].conflict = True
        # measurement conflicts: the same (device, metric, sourceTs) with another value or status code (spec 264)
        for station, ss in samples_by_station.items():
            triples: dict[tuple, set] = {}
            for s in ss:
                if s.ts is not None and s.skey not in withdrawn:
                    triples.setdefault((s.device, s.member.metric, s.ts), set()).add((vkey(s.member.value), s.member.uaStatusCode))
            bad = {t for t, vs in triples.items() if len(vs) > 1}
            for s in ss:
                if s.ts is not None and (s.device, s.member.metric, s.ts) in bad:
                    s.conflict = True
            if bad:
                for disp in disps:
                    if disp.delivery.topic == MESSAGES and disp.part.startswith("member:") and disp.disposition in ("accepted", "duplicate"):
                        m = disp.delivery.read.parsed
                        mem = next((x for x in m.members if "member:" + x.metric == disp.part), None)
                        if mem is not None and (m.device, mem.metric, mem.sourceTs) in bad:
                            disp.disposition, disp.reason = "conflict", "measurement-conflict"
                            if disp.delivery not in quarantine:
                                quarantine.append(disp.delivery)

        # S12: what each numbered message says, by delivery: (cut, message identity, number, its largest admitted time in no conflict)
        said: dict[str, list] = {}
        for d, m in [*untimed, *messages]:
            if m.number is None or (m.edge, m.device, m.birthPublishTs, m.bdSeq) in changed:
                continue
            ts = []
            for mem in m.members:
                if mem.sourceTs is None:
                    continue
                skey = d.memo.get(("sample", mem.metric)) or key_text(inputs.sample_id(m, mem.metric))
                smp = sample_of.get(skey)
                if smp is not None and not smp.conflict and all(x.reason != "identity-conflict" for _, x in sample_seen[skey]):
                    ts.append(mem.sourceTs)
            said.setdefault(m.device, []).append((d.cut, key_text(inputs.message_id(m)), m.number, max(ts, default=None), all(x.sourceTs is None for x in m.members)))

        # per station: visits, sessions, attribution, bodies
        work: dict[str, dict] = {}
        rows: dict[str, dict] = {}
        digests: dict[str, str] = {}
        visits_out: dict[str, list] = {}
        lives_of: dict[str, list] = {}
        counted: dict[str, dict] = {}
        for station in self.rs.stations if only is None else [only]:
            W = w1.get(station)
            ss = samples_by_station[station]
            obs_times: dict[str, list] = {}
            for s in ss:
                if s.ts is not None and not s.conflict:
                    obs_times.setdefault(s.device, []).append(s.ts)
            for v in obs_times.values():
                v.sort()
            devices = sorted({x for x in self.definitions if self.station_of(x) == station} | {x for x in sessions if self.station_of(x) == station})

            def known(cut, w):
                """The sessions of every device from what was delivered up to a cut (None: all), at W1 = w."""
                out = {}
                for dev in devices:
                    times = obs_times.get(dev, []) if cut is None else \
                        sorted(s.ts for s in ss if s.device == dev and s.ts is not None and not s.conflict and s.cut <= cut)

                    def before(t, times=times):
                        i = bisect.bisect_left(times, t)
                        return times[i - 1] if i > 0 else None
                    out[dev] = sessions_of([s for c, s in sessions.get(dev, []) if cut is None or c <= cut], before, w)
                    numbered = [x for x in said.get(dev, []) if cut is None or x[0] <= cut]
                    if numbered:
                        apply_evidence(out[dev], evidence_of(claims_of(numbered), self.max_missing, self.P))
                return out
            dev_sessions = known(None, W)
            occ_visits = visits_of(station, occ[station], self.rs.occupancy, W)
            held: dict[str, tuple] = {}
            lives = []
            if self.mode != "plc-stamped":
                moments = [(c, admission(c, station)) for c in sorted({d.cut for d in deliveries})]
                lives = [(v, self._lives(v, occ[station], moments)) for v in occ_visits]
                held = self._expired(station, lives, deliveries, admission)
                if held:
                    occ_visits = visits_of(station, occ[station], self.rs.occupancy, W, {k: x[0] for k, x in held.items()})
            if self.mode == "plc-stamped":
                evidence = {dev: evidence_of(claims_of(said[dev]), self.max_missing, self.P) for dev in devices if dev in said}
                vs = self.plc_visits_of(station, ss, W, disps, evidence)
                if self.cross_check != "occupancy":
                    occ_visits = []
            else:
                vs = occ_visits
            # an expired plc-stamped visit stays as it was (spec 536): session events and sample numbers that came after its expiry do not reach it
            cuts = [] if self.mode != "plc-stamped" else \
                sorted({c for dev in devices for c, _ in sessions.get(dev, [])} | {x[0] for dev in devices for x in said.get(dev, [])})
            bounds = [(c, admission(c, station)) for c in cuts]
            views: dict[int, dict] = {}
            for v in vs:
                expiry = (v.leave if v.leave is not None else v.enter) + self.H + self.L
                if v.fixed is not None:
                    expiry = v.fixed[0]
                later = next(((c, aw) for c, aw in bounds if aw is not None and aw >= expiry), None)
                if later is not None:
                    if later[0] not in views:
                        views[later[0]] = known(later[0] - 1, later[1])
                    v.then = views[later[0]]
                if v.fixed is not None:     # and so do its record and the rows of its samples, whatever comes later (S3)
                    first = next((x for x in ((c, admission(c, station)) for c in sorted({d.cut for d in deliveries}))
                                  if x[1] is not None and x[1] >= v.fixed[0]), None)
                    r = None if first is None else self._before(station, first, deliveries, admission)
                    if r is not None and key_text(v.ref) in r.work_records:
                        held[key_text(v.ref)] = (v.retraction, r.work_records[key_text(v.ref)], r.counted[key_text(v.ref)])
            self.attribute(station, ss, vs, dev_sessions, occ_visits)
            fixed = {k: row for x in held.values() for k, row in x[2].items()}
            if fixed:       # what an expired visit's record counts stays with it, and counts for no other visit
                taken = {s.triple: fixed[s.skey] for s in ss if s.skey in fixed}
                for s in ss:
                    if s.triple in taken:
                        s.candidate = None
                        if s.skey in fixed:
                            s.row = fixed[s.skey]
                        elif s.row["state"] != "quarantined":    # another delivery of that observation (S2) belongs where it does
                            s.row = {**taken[s.triple], "active": s.row["active"]}
            if self.mode != "plc-stamped":      # only the sessions of its device can change the row of a sample past its bound
                late = [s for s in ss if s.ts is not None and s.device in session_devices]
                if late:
                    done = self._final(station, late, lives, moments, deliveries, admission)
                    for s in late:
                        s.row = done.get(s.skey, s.row)
            by_candidate: dict[int, list] = {}
            ref_texts: dict[int, str] = {}
            for s in ss:
                rows[s.skey] = s.row
                digests[s.skey] = row_digest(s, ref_texts)
                if s.candidate is not None:
                    by_candidate.setdefault(id(s.candidate), []).append(s)
            for v in vs:
                if key_text(v.ref) in held:
                    work[key_text(v.ref)] = held[key_text(v.ref)][1]
                    continue
                if self.mode == "plc-stamped":
                    counted[key_text(v.ref)] = {s.skey: s.row for s in by_candidate.get(id(v), [])}
                else:
                    lo, hi = self.interval_j(v, W)
                    counted[key_text(v.ref)] = {s.skey: s.row for s in by_candidate.get(id(v), []) if lo <= s.ts < hi
                                                and (s.row["state"] == "attributed" or s.row["reason"] == "bad-quality")}
                body = self.work_record_body(v, by_candidate.get(id(v), []), dev_sessions if v.then is None else v.then, W)
                work[key_text(v.ref)] = body
            visits_out[station] = vs
            lives_of[station] = lives
        joining_rows = {}
        for station, records in joined.items():
            if only is not None or not records:
                continue

            def at(cut, w, station=station):
                now = cut is None
                seen = visits_out[station] if now else self._before(station, (cut, w), deliveries, admission).visits[station]
                if self.mode == "plc-stamped":
                    return seen, [v.window(self.tolE, self.tolL) for v in seen if v.fixed is None]
                # an open visit expires before a record it holds is past its time, as in _final
                lives = [(v, self._lives(v, occ[station], [(INF, w)])) for v in seen] if now else lives_of[station]
                return seen, [(v.enter - self.tolE, leave + self.tolL) for v, (closed, _) in lives for leave, c in closed if c == (INF if now else cut)]
            # one progress is one moment, named by the first cut it closes: what merged cuts brought is read together, in contract order
            first: dict = {}
            for c in sorted({d.cut for d in deliveries}):
                first.setdefault(closing(c, station), c)
            moments = [(c, admission(c, station)) for c in sorted(first.values())] + [(None, w1.get(station))]
            read = sorted(((first[closing(d.cut, station)], contract_key(d)[1:], d.read.value, u) for d, u in records), key=lambda x: x[:2])
            joining_rows.update(joining.rows_through([(c, v, u) for c, _, v, u in read], moments, at, visits_out[station], self.tolE, self.tolL, self.tolE + self.H + self.L))
        return Result(work, rows, disps, visits_out, quarantine, digests, counted, joining_rows)

    def of_joining_device(self, d: Delivery) -> bool:
        """Whether the reject collector judges ``d`` because its device sends joining records; a starved station never holds it back."""
        return d.topic in (MESSAGES, SESSIONS) and d.read.parsed is not None and d.read.parsed.device in self.joining

    def _joining(self, d: Delivery, m: inputs.Message, ident: dict) -> Disposition:
        """The door's judgement of a joining record: no sample, no number (S12), no event time, no session; S13 reads the sound ones."""
        refs = {}
        if m.device not in self.joining:
            reason = "unknown-device"
        elif m.definitionSha256 != self.definitions[m.device]["sha256"]:
            reason = "definition-mismatch"
        else:
            reason, refs = joining.judge(d.read.value, self.joining[m.device])
        return Disposition(d, MESSAGES, ident, "message", "accepted" if reason == "outside-sample-rules" else "rejected", reason, {**_refs(d), **refs})

    # -- occupancy sweep -------------------------------------------------------------------------------------------------------

    def _occupancy(self, d: Delivery, occ: dict, admission, disps: list, quarantine: list) -> None:
        r = d.read
        ident = identity_of(d)
        if r.rejected:
            disps.append(Disposition(d, OCCUPANCY, ident or d.origin, "event", "rejected", "schema-invalid", _refs(d, r.check)))
            return
        o: inputs.Occupancy = r.parsed
        part = "errorDeclaration" if o.errorDeclaration is not None else "event"
        bad = self.occupancy_check(o)
        if bad is not None:
            disps.append(Disposition(d, OCCUPANCY, ident, part, bad[0], bad[1], _refs(d, bad[2])))
            return
        station = o.readPoint
        idents = occ[station]
        aw = admission(d.cut, station)
        arriving = o.bizStep == self.rs.occupancy["enter"]["bizStep"]
        target = (o.source, o.eventId) if arriving else (o.source, o.arrivalEventId)
        # admission is judged against the visit as it stood at the last committed progress: the inputs of earlier cuts
        committed = self._as_of(idents, d.cut)
        current = {self._ref_key(v.ref): v for v in visits_of(station, committed, self.rs.occupancy, None)}
        visit = current.get(target)
        disp = Disposition(d, OCCUPANCY, ident, part, "accepted", "accepted", _refs(d))
        # S3 admission against the cut's admissionW
        if aw is not None:
            if visit is not None and (o.errorDeclaration is not None or not arriving):
                expires = (visit.leave if visit.leave is not None else visit.enter) + self.H + self.L
            else:
                expires = o.eventTime + self.H + self.L
            if aw >= expires:
                disp.disposition = "replay-required"
                disp.reason = "correction-beyond-horizon" if o.errorDeclaration is not None else "beyond-horizon"
                disps.append(disp)
                return
        content = _business(r.value)
        declaration = canon.canonical_bytes(o.errorDeclaration) if o.errorDeclaration is not None else None
        rec = idents.setdefault((o.source, o.eventId), OccIdentity(o.source, o.eventId))
        entry = OccDelivery(disp, o, content, declaration)
        if any(s.content != content for s in rec.stored):
            rec.conflict = True
            for s in rec.stored + [entry]:
                s.disposition.disposition, s.disposition.reason = "conflict", "identity-conflict"
                if s.disposition.delivery not in quarantine:
                    quarantine.append(s.disposition.delivery)
        elif rec.conflict:
            disp.disposition, disp.reason = "conflict", "identity-conflict"
            quarantine.append(d)
        else:
            decls = {s.declaration for s in rec.stored if s.declaration is not None}
            plain = any(s.declaration is None for s in rec.stored)
            if declaration is None:
                if plain:
                    disp.disposition, disp.reason = "duplicate", "identical-redelivery"
            elif declaration in decls:
                disp.disposition, disp.reason = "duplicate", "identical-redelivery"
            elif decls:
                rec.correction_conflict = True
                for s in [x for x in rec.stored if x.declaration is not None] + [entry]:
                    s.disposition.disposition, s.disposition.reason = "conflict", "correction-conflict"
                    if s.disposition.delivery not in quarantine:
                        quarantine.append(s.disposition.delivery)
            if disp.disposition == "accepted" and aw is not None and visit is not None and visit.leave is not None \
                    and aw >= visit.leave + self.L:
                disp.reason = "late-after-settlement"
        rec.stored.append(entry)
        disps.append(disp)

    @staticmethod
    def _as_of(idents: dict, cut: int) -> dict:
        """The stored identities as the cuts before ``cut`` left them."""
        out = {k: OccIdentity(x.source, x.event_id, [y for y in x.stored if y.disposition.delivery.cut < cut], x.conflict, x.correction_conflict)
               for k, x in idents.items()}
        for x in out.values():
            x.conflict = len({y.content for y in x.stored}) > 1
            x.correction_conflict = len({y.declaration for y in x.stored if y.declaration is not None}) > 1
        return out

    @staticmethod
    def _ref_key(ref: dict) -> tuple:
        return (ref["source"], ref["arrivalEventId"])

    # -- S9 attribution --------------------------------------------------------------------------------------------------------

    def _candidates(self, t, windows, starts):
        i = bisect.bisect_right(starts, t)
        return [v for (lo, hi, v) in windows[:i] if lo <= t < hi]

    @staticmethod
    def _pick(t, cands):
        """S9's choice among candidates: exactly one non-retracted -> it; none non-retracted -> the retracted one whose actual
        interval contains t (exactly one); otherwise ambiguous. Returns (visit or None, reason or None)."""
        if not cands:
            return None, "no-occupancy"
        live = [v for v in cands if v.retraction is None]
        if len(live) == 1:
            return live[0], None
        if len(live) > 1:
            return None, "ambiguous"
        inside = [v for v in cands if v.actual()[0] <= t < v.actual()[1]]
        if len(inside) == 1:
            return inside[0], None
        return None, "ambiguous"

    def active_of(self, s: Sample):
        act = self.rs.activity_of(s.device)
        if act is None:
            return "unknown"
        mem = next((x for x in s.message.members if x.metric == act.metric), None)
        if mem is None or not isinstance(mem.value, bool):
            return "unknown"
        if quality_class(mem.uaStatusCode, self.uncertain) not in ("good", "uncertain-accepted"):
            return "unknown"
        return mem.value

    def attribute(self, station: str, ss: list, vs: list, dev_sessions: dict, occ_visits: list) -> None:
        if self.mode == "plc-stamped":
            return self._attribute_plc(station, ss, vs, dev_sessions, occ_visits)
        windows = sorted(((*v.window(self.tolE, self.tolL), v) for v in vs), key=lambda w: (w[0], key_text(w[2].ref)))
        starts = [w[0] for w in windows]
        for s in sorted(ss, key=lambda x: (-1 if x.ts is None else x.ts, x.skey)):
            state, reason, to = "unattributed", None, None
            if s.ts is None:
                reason = "no-source-timestamp"
            elif s.conflict:
                state, reason = "quarantined", "measurement-conflict"
            else:
                blind, blind_reason = self._pick(s.ts, self._candidates(s.ts, windows, starts))
                s.candidate = blind
                sess = dev_sessions.get(s.device, DeviceSessions())
                if not finite(s.member.value):
                    reason = "non-finite"
                    s.candidate = None
                elif s.qclass in ("bad", "uncertain-rejected"):
                    reason = "bad-quality"
                elif _inside(s.ts, sess.down):
                    reason = "outside-session"
                    s.candidate = None
                elif _inside(s.ts, sess.unknown):
                    reason = "session-ambiguous"
                    s.candidate = None
                elif blind is not None:
                    state, to = "attributed", blind.ref
                else:
                    reason = blind_reason
            s.row = {"sourceTs": s.ts, "state": state, "reason": reason, "active": self.active_of(s), "attributedTo": to}

    def _lives(self, v, idents: dict, bounds: list) -> tuple:
        """One visit through ``bounds`` (every cut that brought something, with its admissionW), judged in each cut by what had come before
        it, so a departure cancelled later does not move an expiry into the past: ``(spans, first)``. ``spans``: (leave, from, to) while it was
        online and closed, ``to`` exclusive; ``first``: the first ``(cut, admissionW)`` that finds it expired, or None."""
        ref = self._ref_key(v.ref)
        own = {k: x for k, x in idents.items() if k == ref or any((y.occ.source, y.occ.arrivalEventId) == ref for y in x.stored)}
        changes = sorted({y.disposition.delivery.cut for x in own.values() for y in x.stored})
        spans, n, then = [], -1, None
        for c, aw in bounds:
            if bisect.bisect_left(changes, c) != n:
                n = bisect.bisect_left(changes, c)
                then = next((x for x in visits_of(None, self._as_of(own, c), self.rs.occupancy, None) if x.ref == v.ref), None)
            if then is None:
                continue
            if aw is not None and aw >= (then.leave if then.leave is not None else then.enter) + self.H + self.L:
                return spans, (c, aw)
            if then.leave is not None:
                spans.append((then.leave, c))
        return spans, None

    def _before(self, station: str, first: tuple, deliveries: list, admission) -> "Result":
        """The evaluation of what was delivered before the cut ``first[0]``, at the W1 that cut was admitted with."""
        before = [d for d in deliveries if d.cut < first[0]]
        kept = self._expiries.get((station, first))
        if kept is None or len(kept[0]) != len(before) or any(a is not b for a, b in zip(kept[0], before)):
            kept = self._expiries[(station, first)] = (before, self.evaluate(before, admission, {station: first[1]}, only=station))
        return kept[1]

    def _final(self, station: str, ss: list, lives: list, bounds: list, deliveries: list, admission) -> dict[str, dict]:
        """S3 under occupancy-join: sample key -> its row, once final: no arrival that is still admitted can claim the sample, and no visit
        whose window contains it is online. (An open visit expires before the bound of any sample it contains.) ``ss``: the samples to look at."""
        at = {c: i for i, (c, _) in enumerate(bounds)}
        spans = [(v.enter - self.tolE, leave + self.tolL, at[c]) for v, (closed, _) in lives for leave, c in closed]
        admitted = [-1 if aw is None else aw for _, aw in bounds]
        firsts: dict[tuple, list] = {}
        for s in ss:
            i = bisect.bisect_left(admitted, s.ts + self.tolE + self.H + self.L)
            if i == len(bounds):
                continue
            held = {j for lo, hi, j in spans if j >= i and lo <= s.ts < hi}
            while i in held:
                i += 1
            if i < len(bounds):
                firsts.setdefault(bounds[i], []).append(s.skey)
        out = {}
        for first in sorted(firsts):
            rows = self._before(station, first, deliveries, admission).samples
            out.update({k: rows[k] for k in firsts[first] if k in rows})
        return out

    def _expired(self, station: str, lives: list, deliveries: list, admission) -> dict[str, tuple]:
        """S3 under occupancy-join: visit key -> (retraction, work record body, rows of the samples it counts) of every visit whose online
        state expired before the last of these deliveries came. All three stay as they were, so they are read from an evaluation of what
        was delivered until then; nothing delivered since needs undoing."""
        out = {}
        for v, (_, first) in sorted(lives, key=lambda x: x[1][1] or (0,)):
            key = key_text(v.ref)
            if first is None:
                continue
            r = self._before(station, first, deliveries, admission)
            if key in r.work_records:
                then = next(x for x in r.visits[station] if x.ref == v.ref)
                out[key] = (then.retraction, r.work_records[key], r.counted[key])
        return out

    def _attribute_plc(self, station, ss, vs, dev_sessions, occ_visits):
        for s in sorted(ss, key=lambda x: (-1 if x.ts is None else x.ts, x.skey)):
            state, reason, to = "unattributed", None, None
            sess = dev_sessions.get(s.device, DeviceSessions())
            blind = None
            if s.ts is None:
                reason = "no-source-timestamp"
            elif s.conflict:
                state, reason = "quarantined", "measurement-conflict"
            elif s.device in self.identity_entries and not self._coherent_sample(s):
                reason = "incoherent-snapshot"
            else:
                found = [v for v in vs if s.device in v.per_equipment and v.takes(s)
                         and v.per_equipment[s.device][0] <= s.ts < (v.per_equipment[s.device][1] if v.per_equipment[s.device][1] is not None else INF)]
                past = [(v, v.then.get(s.device, DeviceSessions())) for v in found
                        if v.then is not None and s.qclass not in ("bad", "uncertain-rejected")]     # quality comes first
                out = [v for v, x in past if _inside(s.ts, x.down) or _inside(s.ts, x.unknown)]
                found = [v for v in found if v not in out]     # an expired visit takes no sample that was not its own then
                blind = found[0] if len(found) == 1 else None
                if blind is not None and blind.then is not None:
                    sess = blind.then.get(s.device, DeviceSessions())
                if not finite(s.member.value):
                    reason = "non-finite"
                    blind = None
                elif s.qclass in ("bad", "uncertain-rejected"):
                    reason = "bad-quality"
                elif _inside(s.ts, sess.down):
                    reason, blind = "outside-session", None
                elif _inside(s.ts, sess.unknown):
                    reason, blind = "session-ambiguous", None
                elif blind is not None:
                    state, to = "attributed", blind.ref
                    if self.cross_check == "occupancy":
                        for ov in occ_visits:
                            lo, hi = ov.enter, (ov.leave if ov.leave is not None else INF)
                            if ov.retraction is None and lo <= s.ts < hi and ov.unit_id != blind.unit_id:
                                reason = "identity-mismatch"
                                break
                else:
                    reason = "ambiguous" if len(found) > 1 else "no-occupancy"
            s.candidate = blind
            s.row = {"sourceTs": s.ts, "state": state, "reason": reason, "active": self.active_of(s), "attributedTo": to}

    # -- P1-P2 ------------------------------------------------------------------------------------------------------------------

    def _identity_members(self, device: str) -> dict:
        e = self.identity_entries.get(device)
        if e is None:
            return {}
        return {"unit": self.rs.members[e["unitMemberRef"]].metric, "visit": self.rs.members[e["visitMemberRef"]].metric,
                "present": self.rs.members[e["presentMemberRef"]].metric}

    def _coherent_sample(self, s: Sample) -> bool:
        """``_coherent`` of the sample's message, a function of that delivered message alone: kept on its delivery."""
        c = s.memo.get("coherent")
        if c is None:
            c = s.memo["coherent"] = self._coherent(s.device, s.message)
        return c

    def _coherent(self, device: str, m: inputs.Message) -> bool:
        names = [x.metric for x in self.rs.members.values() if x.equipment_path == device and x.role in
                 (MEASUREMENT, ACTIVITY, IDENTITY_UNIT, IDENTITY_VISIT, IDENTITY_PRESENT)]
        by = {x.metric: x for x in m.members}
        ts = set()
        for n in names:
            x = by.get(n)
            if x is None or x.sourceTs is None:
                return False
            ts.add(x.sourceTs)
        return len(ts) == 1

    def _witnessed(self, device: str, start: int, visit: str, seen: list, evidence: dict) -> bool:
        """P4: whether the equipment was seen just before the visit's first true: its latest valid snapshot before ``start`` is at most
        ``(maxMissingPeriods + 1) * expectedPeriodMs`` older and, when both carry a sample number, no number between them is missing.
        ``seen``: the equipment's valid snapshots as sorted (sourceTs, message identity, number, visit, present)."""
        i = bisect.bisect_left(seen, (start, ""))
        if i == 0 or start - seen[i - 1][0] > (self.max_missing + 1) * self.P:
            return False
        a = seen[i - 1][2]
        b = next((x[2] for x in seen[i:] if x[0] == start and x[3] == visit and x[4]), None)
        return a is None or b is None or (device in evidence and evidence[device].unbroken(a, b))

    def _snapshot(self, s: Sample):
        """(unit, visitId, present) of the sample's message when it is a valid snapshot, else None: kept on its delivery."""
        if "snapshot" not in s.memo:
            x = None
            if self._valid_snapshot(s):
                im, by = self._identity_members(s.device), {y.metric: y.value for y in s.message.members}
                x = (by[im["unit"]], by[im["visit"]], by[im["present"]])
            s.memo["snapshot"] = x
        return s.memo["snapshot"]

    def _valid_snapshot(self, s: Sample) -> bool:
        if not self._coherent_sample(s):
            return False
        im = self._identity_members(s.device)
        by = {x.metric: x for x in s.message.members}
        u, v, p = by[im["unit"]], by[im["visit"]], by[im["present"]]
        return isinstance(u.value, str) and isinstance(v.value, str) and isinstance(p.value, bool) and \
            all(quality_class(x.uaStatusCode, self.uncertain) in ("good", "uncertain-accepted") for x in (u, v, p))

    @staticmethod
    def _lifecycles(said: dict, upto) -> tuple[dict, dict]:
        """P2 per equipment from the snapshots delivered up to a cut (None: all): visitId -> {device -> {start, unit, last (its latest
        true before the close), close, change, after}} and visitId -> its unit IDs. A sourceTs at which the equipment said two
        different things counts for nothing."""
        per: dict[str, dict] = {}
        units: dict[str, set] = {}
        for dev, by_ts in said.items():
            current = None               # the visit this equipment has open
            for t in sorted(by_ts):
                x = [y for y, c in by_ts[t].items() if upto is None or c <= upto]
                if len(x) != 1:
                    continue
                u, vi, pr = x[0]
                units.setdefault(vi, set()).add(u)
                if current is not None and (vi != current if pr else vi == current):
                    per[current][dev].update(close=t, change=pr)
                    current = None
                if not pr:
                    continue
                e = per.setdefault(vi, {}).get(dev)
                if e is None:
                    per[vi][dev] = {"start": t, "unit": u, "last": t, "close": None, "change": False, "after": False}
                    current = vi
                elif e["close"] is None:
                    e["last"] = t
                else:
                    e["after"] = True
        return per, units

    def plc_visits_of(self, station: str, ss: list, W, disps: list, evidence: dict) -> list[Visit]:
        """P1-P2: per identified equipment of the station, the valid snapshots ordered by sourceTs give each visitId's start (the
        earliest present=true) and its close (the earliest later present=false with the same id, or present=true with another id, which
        is missing-visit-close). The boundary is inconsistent when the equipment start at different times, when those that closed did
        so at different times, when one is still present at or after another's close, or when a true follows the close. An equipment
        that has only not reported a close yet claims no boundary. A visit past its onlineExpiresAt stays as it was then (spec 536)."""
        said: dict[str, dict] = {}   # device -> {ts: {(unit, visitId, present): the first cut that delivered it}}
        for s in ss:
            if s.ts is not None and s.device in self.identity_entries:
                x = self._snapshot(s)
                if x is not None:
                    d = said.setdefault(s.device, {}).setdefault(s.ts, {})
                    d[x] = min(s.cut, d.get(x, s.cut))
        per, units = self._lifecycles(said, None)
        last = {vi: None for vi in per}          # visitId -> the last cut its lifecycle reads, None while it is online
        fixed: dict[str, tuple] = {}
        first_expiry = min((e["start"] for devs in per.values() for e in devs.values()), default=0) + self.H + self.L
        if per and W is not None and W >= first_expiry:
            admissions = {}
            for s in ss:
                if s.device in said and s.admission is not None:
                    admissions[s.cut] = s.admission
            cuts = sorted({c for by_ts in said.values() for x in by_ts.values() for c in x.values()})
            for i, c in enumerate(cuts):
                until = admissions.get(cuts[i + 1]) if i + 1 < len(cuts) else W   # the station's W1 before the next snapshot arrives
                if until is None or until < first_expiry:
                    continue
                then, then_units = self._lifecycles(said, c)
                for vi, devs in then.items():
                    if vi in fixed:
                        continue
                    ended = all(e["close"] is not None and not e["change"] for e in devs.values())
                    expiry = (max(e["close"] for e in devs.values()) if ended else min(e["start"] for e in devs.values())) + self.H + self.L
                    if until >= expiry:
                        fixed[vi] = (expiry, c)
                        per[vi], units[vi], last[vi] = devs, then_units[vi], c
        contradicted = {(dev, ts) for dev, by_ts in said.items() for ts, x in by_ts.items() if len(x) > 1}
        seen: dict[str, dict] = {}   # device -> message identity -> (sourceTs, message identity, number, visit, present, cut) of its valid snapshot
        for s in ss:
            if s.ts is not None and s.device in said and (s.device, s.ts) not in contradicted and self._snapshot(s) is not None:
                k = s.memo.get("message")
                if k is None:
                    k = s.memo["message"] = key_text(inputs.message_id(s.message))
                _, vi, pr = self._snapshot(s)
                seen.setdefault(s.device, {}).setdefault(k, (s.ts, k, s.message.number, vi, pr, s.cut))
        ordered = {dev: sorted(x.values(), key=lambda y: y[:2]) for dev, x in seen.items()}
        out = []
        for vi, devs in per.items():
            starts = {e["start"] for e in devs.values()}
            closes = {e["close"] for e in devs.values() if e["close"] is not None}
            enter = min(starts)
            first_dev = min(devs, key=lambda d: (devs[d]["start"], d))
            unit = devs[first_dev]["unit"]
            v = Visit({"mode": "plc-stamped", "namespace": self.namespace, "station": station, "visitId": vi}, station, unit, None, enter)
            still = any(e["close"] is None and closes and e["last"] >= min(closes) for e in devs.values())
            if len(starts) > 1 or len(closes) > 1 or still or any(e["after"] for e in devs.values()):
                v.reasons.add("inconsistent-visit-boundary")
            changes = [e["close"] for e in devs.values() if e["change"]]
            if changes:
                v.reasons.add("missing-visit-close")
                v.attribution_end = min(changes)
            elif all(e["close"] is not None for e in devs.values()):
                v.leave = max(closes)    # every equipment has ended; ends that differ keep the visit insufficient (above)
            if len(units.get(vi, set())) > 1:
                v.retraction = {"reason": "input-conflict", "errorReason": None}
                v.valid_arrival = False
            for dev, e in devs.items():
                v.per_equipment[dev] = (e["start"], e["close"])
                known = ordered.get(dev, [])
                if last[vi] is not None:
                    known = [x for x in known if x[5] <= last[vi]]
                if not self._witnessed(dev, e["start"], vi, known, evidence):
                    v.reasons.add("unwitnessed-visit-start")
            v.fixed = fixed.get(vi)
            out.append(v)
        conflicted = {vi for vi, us in units.items() if len(us) > 1}
        if conflicted:
            for disp in disps:
                if disp.delivery.topic != MESSAGES or not disp.part.startswith("member:"):
                    continue
                m = disp.delivery.read.parsed
                im = self._identity_members(m.device)
                if not im or disp.part[len("member:"):] not in im.values():
                    continue
                by = {x.metric: x for x in m.members}
                if by.get(im["visit"]) is not None and by[im["visit"]].value in conflicted and disp.disposition == "accepted":
                    disp.disposition, disp.reason = "conflict", "identity-conflict"
        return sorted(out, key=lambda v: (v.enter, key_text(v.ref)))

    # -- S5, S6: coverage and the work record body ---------------------------------------------------------------------------

    def interval_j(self, v: Visit, W) -> tuple[int, int]:
        if v.leave is not None:
            return v.enter, v.leave
        bounds = [v.enter + self.H]
        if W is not None:
            bounds.append(W)
        if v.attribution_end is not None:
            bounds.append(v.attribution_end)
        return v.enter, min(bounds)

    def slots(self, lo: int, hi: int) -> int:
        return 0 if hi <= lo else -(-(hi - lo) // self.P)

    def coverage(self, v: Visit, ss: list, dev_sessions: dict, W) -> dict:
        """S6 for one visit: members[], equipmentEvidence[], samplesDigest, coverage and the coverage-derived reasons."""
        lo, hi = self.interval_j(v, W)
        n = self.slots(lo, hi)
        station = v.station
        obs: dict[tuple, Sample] = {}
        for s in ss:
            if s.candidate is v and s.ts is not None and lo <= s.ts < hi and s.mapping is not None \
                    and s.row["state"] in ("attributed", "unattributed") and (s.row["state"] == "attributed" or s.row["reason"] == "bad-quality"):
                obs.setdefault(s.mid, s)
        by_member: dict[str, list] = {}
        for s in obs.values():
            by_member.setdefault(s.mapping.mapping_id, []).append(s)
        P = self.P

        def slot(t):
            return (t - lo) // P

        member_stats = {}
        for mid, m in self.rs.members.items():
            if m.station != station:
                continue
            os = by_member.get(mid, [])
            observed = {slot(s.ts) for s in os}
            bad = {slot(s.ts) for s in os if s.qclass == "bad"}
            member_stats[mid] = (len(observed), n - len(observed), len(bad))
        reasons = set()
        members = []
        required = self.rs.required_members_of(station)
        listed = sorted(set(required) | {mid for mid in by_member if self.rs.members[mid].role == MEASUREMENT})
        for mid in listed:
            m = self.rs.members[mid]
            observed, missing, bad = member_stats[mid]
            entry = {"mappingId": mid, "metric": m.metric, "equipmentPath": m.equipment_path, "valueType": m.value_type,
                     "observedPeriods": observed, "missingPeriods": missing, "badSlots": bad}
            acc = sorted((s for s in by_member.get(mid, []) if s.accepted_quality),
                         key=lambda s: (s.ts, tuple(s.sid[f] for f in ("edge", "device", "birthPublishTs", "metric", "bdSeq", "seq", "publishTs"))))
            vals = [s.member.value for s in acc]
            last = vals[-1] if vals else None
            if m.value_type == "Double":
                nums = [x for x in vals if isinstance(x, float)]
                entry.update({"count": len(vals), "min": min(nums) if nums else None, "max": max(nums) if nums else None, "last": last})
            elif m.value_type == "Boolean":
                entry.update({"count": len(vals), "trueCount": sum(1 for x in vals if x is True), "last": last})
            else:
                entry.update({"count": len(vals), "distinctCount": len({vkey(x) for x in vals}), "last": last})
            members.append(entry)
            if n > 0:
                if mid in required and missing > self.max_missing:
                    reasons.add("missing-periods")
                if mid in required and observed == 0:
                    reasons.add("no-observed-periods")
                if observed and bad / observed > self.max_bad_share:
                    reasons.add("bad-share-exceeded")
        equipment = sorted({m.equipment_path for m in self.rs.members.values() if m.station == station})
        evidence = []
        for q in equipment:
            sess = dev_sessions.get(q, DeviceSessions())
            gaps = _overlaps(sess.gaps, lo, hi)
            unknown_sessions = _overlaps(sess.unknown, lo, hi)
            act = self.rs.activity_of(q)
            active, inactive, unknown_periods = [], [], 0
            if act is not None and n > 0:
                active, inactive, unknown_periods = self.activity(by_member.get(act.mapping_id, []), lo, hi, unknown_sessions)
                if unknown_periods > self.max_missing:
                    reasons.add("unknown-activity")
            contributing = [s for mid, os in by_member.items() if self.rs.members[mid].equipment_path == q for s in os]
            if not contributing:
                continue
            meas = self.rs.measurements_of(q)
            if meas:
                observed = min(member_stats[x][0] for x in meas)
                missing = max(member_stats[x][1] for x in meas)
                bad = max(member_stats[x][2] for x in meas)
                bad_share = any(member_stats[x][0] and member_stats[x][2] / member_stats[x][0] > self.max_bad_share for x in meas)
            else:
                observed, missing = member_stats[act.mapping_id][0], member_stats[act.mapping_id][1]
                bad, bad_share = 0, False
            if unknown_periods > 0 or unknown_sessions:
                status = "unknown"
            elif missing > self.max_missing or gaps or bad_share:
                status = "incomplete"
            else:
                status = "complete"
            evidence.append({
                "equipmentPath": q,
                "memberRefs": sorted({s.mapping.mapping_id for s in contributing}),
                "activityIntervals": [[a, b] for a, b in active],
                "inactiveIntervals": [[a, b] for a, b in inactive],
                "coverage": {"observedPeriods": observed, "missingPeriods": missing, "badSlots": bad,
                             "unknownActivityPeriods": unknown_periods, "sessionGaps": len(gaps), "status": status},
                "samplesDigest": samples_digest(contributing),
            })
        if evidence:
            extremes = [(e["coverage"]["observedPeriods"], e["coverage"]["missingPeriods"], e["coverage"]["badSlots"]) for e in evidence]
        else:
            # no contributing observation yet: the extremes over the required members (spec 356's parenthetical), or over the
            # station's activity members when it has no measurement member (badSlots 0)
            extremes = [member_stats[x] for x in required] or                 [(member_stats[a.mapping_id][0], member_stats[a.mapping_id][1], 0) for q in equipment for a in [self.rs.activity_of(q)] if a is not None]
        cov = {"expectedPeriodMs": P,
               "observedPeriods": min((x[0] for x in extremes), default=0),
               "missingPeriods": max((x[1] for x in extremes), default=n),
               "badSlots": max((x[2] for x in extremes), default=0),
               "sessionGaps": sum(e["coverage"]["sessionGaps"] for e in evidence)}
        if v.retraction is None and n > 0:
            devices = {q for q in equipment}
            for q in devices:
                sess = dev_sessions.get(q, DeviceSessions())
                if _overlaps(sess.gaps, lo, hi):
                    reasons.add("session-gap")
                if _overlaps(sess.unknown, lo, hi):
                    reasons.add("session-ambiguous")
        return {"members": members, "equipmentEvidence": evidence, "samplesDigest": samples_digest(list(obs.values())),
                "coverage": cov, "reasons": reasons}

    def activity(self, os: list, lo: int, hi: int, unknown_sessions: list):
        """Support intervals of one equipment's activity member inside J = [lo, hi): (active, inactive, unknownActivityPeriods)."""
        P = self.P
        os = sorted(os, key=lambda s: s.ts)
        segs = []   # (start, end, kind)
        for i, s in enumerate(os):
            nxt = os[i + 1].ts if i + 1 < len(os) else INF
            if not s.accepted_quality or not isinstance(s.member.value, bool):
                continue
            a, b = max(s.ts, lo), min(nxt, s.ts + P, hi)
            if a < b:
                segs.append((a, b, s.member.value))
        # an unknown session interval is unknown whatever supports it
        cut = []
        for a, b, k in segs:
            pieces = [(a, b)]
            for ua, ub in unknown_sessions:
                nxt_pieces = []
                for pa, pb in pieces:
                    if ub <= pa or ua >= pb:
                        nxt_pieces.append((pa, pb))
                    else:
                        if pa < ua:
                            nxt_pieces.append((pa, ua))
                        if ub < pb:
                            nxt_pieces.append((ub, pb))
                pieces = nxt_pieces
            cut.extend((pa, pb, k) for pa, pb in pieces)
        cut.sort()
        merged: list = []
        for a, b, k in cut:
            if merged and merged[-1][2] == k and merged[-1][1] == a:
                merged[-1] = (merged[-1][0], b, k)
            else:
                merged.append((a, b, k))
        active = [(a, b) for a, b, k in merged if k is True]
        inactive = [(a, b) for a, b, k in merged if k is False]
        known = sorted((a, b) for a, b, _ in merged)
        n = self.slots(lo, hi)
        unknown = 0
        j = 0
        for i in range(n):
            sa, sb = lo + i * P, min(lo + (i + 1) * P, hi)
            # the slot is fully known when the known intervals cover [sa, sb) without a hole
            while j < len(known) and known[j][1] <= sa:
                j += 1
            t, k = sa, j
            while k < len(known) and known[k][0] <= t and t < sb:
                t = max(t, known[k][1])
                k += 1
            if t < sb:
                unknown += 1
        return active, inactive, unknown

    def work_record_body(self, v: Visit, ss: list, dev_sessions: dict, W) -> dict:
        c = self.coverage(v, ss, dev_sessions, W)
        reasons = set(v.reasons) | c["reasons"]
        # an id change also closes a plc-stamped visit: it is missing-visit-close, not missing-departure (spec 532)
        if v.leave is None and "missing-visit-close" not in reasons and W is not None and W >= v.enter + self.H:
            reasons.add("missing-departure")
        settled = v.leave is not None and W is not None and W >= v.leave + self.L
        if v.retraction is not None:
            status = "retracted"
        elif reasons:
            status = "insufficient"
        elif settled:
            status = "complete"
        else:
            status = "provisional"
        if self.lenient and status == "provisional":
            status = "complete"
        body = {
            "unitId": v.unit_id,
            "readPoint": v.station,
            "visitSeq": v.visit_seq,
            "status": status,
            "insufficiencyReasons": sorted(reasons),
            "interval": {"enter": v.enter, "leave": v.leave, "attributionEnd": v.attribution_end},
            "members": c["members"],
            "equipmentEvidence": c["equipmentEvidence"],
            "samplesDigest": c["samplesDigest"],
            "coverage": c["coverage"],
            "attributionMode": self.mode,
            "rulesDigest": self.rules_digest,
        }
        if v.retraction is not None:
            body["retraction"] = dict(v.retraction)
        return body


def samples_digest(samples: list) -> str:
    """JCS SHA-256 of the distinct observations sorted by device, metric, sourceTs, then canonical bytes (spec 354, 356)."""
    seen = {}
    for s in samples:
        seen.setdefault(s.observation_bytes(), s)
    ordered = sorted(seen.items(), key=lambda kv: (kv[1].device, kv[1].member.metric, kv[1].member.sourceTs, kv[0]))
    # the canonical form of an array is its elements' canonical forms joined by commas inside brackets (RFC 8785 3.2.2)
    return canon.sha256(b"[" + b",".join(b for b, _ in ordered) + b"]")


def row_digest(s: Sample, ref_texts: dict) -> str:
    """``canon.digest(s.row)``, kept on the sample's delivery while the row's canonical parts stay the same: a row is
    ``{sourceTs, state, reason, active, attributedTo}`` whose canonical form is a function of the canonical form of each part, so
    equal parts (compared with their types, ``attributedTo`` by its canonical text) give the same digest; ``ref_texts`` holds the
    canonical text of each visit reference of the cut."""
    row = s.row
    if row.keys() != {"sourceTs", "state", "reason", "active", "attributedTo"}:
        return canon.digest(row)
    to = row["attributedTo"]
    if to is None:
        to_text = None
    else:
        to_text = ref_texts.get(id(to))
        if to_text is None:
            to_text = ref_texts[id(to)] = key_text(to)
    parts = tuple((type(row[f]), row[f]) for f in ("sourceTs", "state", "reason", "active")) + (to_text,)
    mk = ("row", s.member.metric)
    cached = s.memo.get(mk)
    if cached is not None and cached[0] == parts:
        return cached[1]
    d = canon.digest(row)
    s.memo[mk] = (parts, d)
    return d


def sample_row_body(s: Sample) -> dict:
    return dict(s.row)


def work_record_body(stage: Stage1, v: Visit, ss: list, dev_sessions: dict, W) -> dict:
    return stage.work_record_body(v, ss, dev_sessions, W)
