package yggdrasil.forseti.core.stage1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.util.*;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.NegativeControls;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.Ids;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.input.Inputs;
import yggdrasil.forseti.core.input.StatusCodes;
import yggdrasil.forseti.core.journal.*;
import yggdrasil.forseti.core.rules.MemberCatalog;
import yggdrasil.forseti.core.rules.RuleSet;

/** The stage-1 decision function (rule sheet S2-S13; {@code plc-stamped} adds P1-P4 through {@link PlcStamped}: the visits are the
 *  stamped lifecycles instead of the occupancy joins, and under {@code crossCheck: none} an occupancy input is not read, so it has no
 *  output and changes no state). {@link #decide} reads only its arguments, the rule set
 *  and the negative controls it was constructed with: no clock, random, file, environment or static mutable state. It takes the state
 *  object, updates it and returns it with the outputs: {@link Row} (work records, samples and joining results; the envelope's {@code pins} and
 *  {@code eventTimeAt} are the adapter's, see {@link #stamp}), {@link Disposition}, {@link QuarantineRecord}, {@link Progress.Stage1} and
 *  {@link Progress.Ledger}. Routing and door rejections (S1) are {@link Routing}'s. */
public final class Stage1 {
    public static final String WORK_RECORDS = "forseti.work-records", SAMPLES = "forseti.samples", JOINING_RESULTS = "forseti.joining-results";

    public record Result(Stage1State state, List<Object> outputs) {}

    final RuleSet rules;
    final NegativeControls controls;
    final MemberCatalog catalog;
    final String rulesDigest;
    final long P, L, H, O, tolE, tolL, maxMissing;
    final double maxBadShare;
    final boolean propagate;
    final String mode;
    /** Non-null under {@code plc-stamped}. */
    final PlcStamped plc;
    private final Map<String, MemberCatalog.Resolved> byDeviceMetric = new HashMap<>();
    private final Map<String, List<String>> equipmentByStation = new HashMap<>();
    private final List<String> stations;

    /** {@link Envelope#ONLINE} or {@link Envelope#REPLAYED}: the cause kind every row this instance emits carries. */
    private final String causeKind;

    public Stage1(RuleSet rules, NegativeControls controls) { this(rules, controls, Envelope.ONLINE); }

    /** {@code causeKind}: {@link Envelope#ONLINE} for an online generation, {@link Envelope#REPLAYED} for a generation replayed in
     *  event-time order (spec 583: an input row keeps its {@code inputKind}, {@code identity} and trigger; a timer row carries
     *  {@code inputKind timer}, {@code identity {deadline}} and no trigger). */
    public Stage1(RuleSet rules, NegativeControls controls, String causeKind) {
        this.causeKind = Envelope.causeKind(causeKind);
        this.mode = rules.attribution().mode();
        if (!VisitClaim.MODE.equals(mode) && !PlcStamped.MODE.equals(mode)) throw new IllegalArgumentException("Stage1 decides occupancy-join and plc-stamped; the rule is " + mode);
        this.rules = rules;
        this.controls = Objects.requireNonNull(controls);
        this.catalog = rules.members();
        this.rulesDigest = rules.rulesDigest();
        var a = rules.attribution();
        this.P = a.expectedPeriodMs(); this.L = a.allowedLatenessMs(); this.H = a.horizonMs(); this.O = a.outOfOrdernessMs();
        this.tolE = a.enterToleranceMs(); this.tolL = a.leaveToleranceMs(); this.maxMissing = a.maxMissingPeriods(); this.maxBadShare = a.maxBadShare();
        this.propagate = "propagate".equals(a.uncertainInput());
        for (MemberCatalog.Resolved r : catalog.byMappingId().values()) {
            byDeviceMetric.put(r.equipmentPath() + "\u0000" + r.metric(), r);
            List<String> eq = equipmentByStation.computeIfAbsent(r.station(), k -> new ArrayList<>());
            if (!eq.contains(r.equipmentPath())) eq.add(r.equipmentPath());
        }
        equipmentByStation.values().forEach(Collections::sort);
        List<String> st = new ArrayList<>(a.stations());
        Collections.sort(st);
        this.stations = List.copyOf(st);
        this.plc = PlcStamped.MODE.equals(mode) ? new PlcStamped(rules) : null;
    }

    /** The negative controls this instance was constructed with. */
    public NegativeControls controls() { return controls; }

    /** The {@code processing-time} negative control's rewrite of one delivered input (plan Task 22): every member {@code sourceTs} of a
     *  process message and the {@code eventTime} of an occupancy event become {@code sequence}, the input's delivery sequence number at
     *  its station; anything else is returned unchanged. The adapter applies it before the input reaches {@link #decide}. */
    public static Inputs.InputRecord processingTime(Inputs.InputRecord r, long sequence) {
        Object p = r.parsed();
        if (p instanceof Inputs.ProcessMessage m) {
            List<Inputs.Member> members = new ArrayList<>();
            for (Inputs.Member x : m.members()) members.add(new Inputs.Member(x.metric(), x.value(), x.uaStatusCode(), x.quality(), x.sourceTs() == null ? null : sequence, x.serverTs()));
            return new Inputs.InputRecord(r.origin(), r.key(), r.rawValue(), r.value(), new Inputs.ProcessMessage(m.edge(), m.device(), m.birthPublishTs(), m.bdSeq(), m.seq(), m.publishTs(), m.bridgeReceivedAt(),
                m.definitionSha256(), List.copyOf(members), m.rejectedMembers(), m.number(), m.recordKind()), r.payloadDigest());
        }
        if (p instanceof Inputs.OccupancyEvent o) {
            ObjectNode v = ((ObjectNode) r.value()).deepCopy();
            Json.putSafe(v, "eventTime", sequence);
            return new Inputs.InputRecord(r.origin(), r.key(), r.rawValue(), v, new Inputs.OccupancyEvent(o.eventId(), sequence, o.recordTime(), o.unitId(), o.bizStep(),
                o.readPoint(), o.visitSeq(), o.arrivalEventId(), o.source(), o.errorDeclaration()), r.payloadDigest());
        }
        return r;
    }

    MemberCatalog.Resolved member(String device, String metric) { return byDeviceMetric.get(device + "\u0000" + metric); }
    List<String> equipmentOf(String station) { return equipmentByStation.getOrDefault(station, List.of()); }

    /** A fresh state for one station's writer; its partition is the station's index in the sorted {@code stations[]}. */
    public Stage1State newState(long generation, String station) {
        int p = stations.indexOf(station);
        if (p < 0) throw new IllegalArgumentException("not a station of the rule: " + station);
        return new Stage1State(generation, station, p, mode);
    }

    /** {@code watermark}: admissionW for {@link Events.Admit} (null before the first progress), W1 for timers and the cut close. */
    public Result decide(Stage1State s, Events.Event e, Long watermark) {
        List<Object> out = new ArrayList<>();
        if (e instanceof Events.Admit a) admit(s, a.record(), watermark, out);
        else if (e instanceof Events.Timer t) timer(s, t, Objects.requireNonNull(watermark, "W1"), out);
        else cutClose(s, (Events.CutClose) e, out);
        return new Result(s, out);
    }

    /** The row with the adapter's pins and engine event time in its envelope. */
    public static Row stamp(Row r, Pins pins, Long eventTimeAt) {
        Envelope e = r.envelope();
        return new Row(r.topic(), r.logicalKey(), r.body(), r.bodyDigest(),
            new Envelope(e.evaluationGeneration(), e.revision(), e.supersedesDigest(), e.cause(), eventTimeAt, e.trigger(), e.basisRevisions(), pins));
    }

    /** A canonical text of one output, for comparisons (a row without its adapter-stamped pins). */
    public static String describe(Object o) {
        ObjectNode n = Json.object();
        if (o instanceof Row r) {
            n.put("row", r.topic());
            n.set("logicalKey", r.logicalKey());
            n.set("body", r.body());
            n.put("bodyDigest", r.bodyDigest());
            Json.putSafe(n, "revision", r.envelope().revision());
            n.put("supersedesDigest", r.envelope().supersedesDigest());
            n.set("cause", r.envelope().cause());
            Envelope.Trigger t = r.envelope().trigger();
            if (t == null) n.putNull("trigger"); else n.set("trigger", Stage1State.origin(new Inputs.Origin(t.topic(), t.partition(), t.offset())));
        } else if (o instanceof Disposition d) n.set("disposition", d.toJson());
        else if (o instanceof Progress p) n.set("progress", p.toJson());
        else if (o instanceof QuarantineRecord q) n.set("quarantine", q.toJson());
        else throw new IllegalArgumentException("not a stage-1 output: " + o);
        return Canonical.utf8(Canonical.bytes(n));
    }

    // ===================================================================================================== emission context

    private final class Ctx {
        final Stage1State s;
        final List<Object> out;
        final ObjectNode cause;
        final Envelope.Trigger trigger;
        final Long eventTimeAt;
        /** The dispositions emitted here. */
        final List<Disposition> judged = new ArrayList<>();
        Ctx(Stage1State s, List<Object> out, ObjectNode cause, Envelope.Trigger trigger, Long eventTimeAt) {
            this.s = s; this.out = out; this.cause = cause; this.trigger = trigger; this.eventTimeAt = eventTimeAt;
        }
        void row(String topic, JsonNode key, ObjectNode body, Revisions chain) {
            String digest = Canonical.digest(body);
            chain.next(s.generation, key, digest).ifPresent(em -> out.add(new Row(topic, key, body, digest,
                new Envelope(s.generation, em.revision(), em.supersedesDigest(), cause, eventTimeAt, trigger, Json.JSON.createArrayNode(), null))));
        }
        void disposition(Inputs.Origin origin, String part, String inputKind, JsonNode identity, String payloadDigest, String digestRule,
                         Disposition.Reason reason, ObjectNode extraRefs) {
            Disposition.Key key = new Disposition.Key(s.generation, origin.topic(), origin.partition(), origin.offset(), part);
            ObjectNode refs = Json.object();
            if ("raw-bytes".equals(digestRule)) refs.put("digestRule", "raw-bytes");
            if (extraRefs != null) refs.setAll(extraRefs);
            Disposition.Body body = new Disposition.Body(inputKind, identity, payloadDigest, reason.kind(), reason, refs);
            s.dispositions.next(s.generation, key.toJson(), body.digest()).ifPresent(em -> { Disposition d = new Disposition(key, body, em.revision()); out.add(d); judged.add(d); });
        }
        ObjectNode quarantine(Inputs.Origin origin, String raw, Disposition.Reason reason, boolean already) {
            if (!already && raw != null) out.add(new QuarantineRecord(s.generation, origin, reason.wire(), Base64.getDecoder().decode(raw)));
            ObjectNode refs = Json.object();
            refs.set("quarantine", QuarantineRecord.ref(origin));
            return refs;
        }
    }

    // ===================================================================================================== admission

    private void admit(Stage1State s, Inputs.InputRecord r, Long admissionW, List<Object> out) {
        String topic = r.origin().topic();
        if (plc != null && !plc.crossCheck && InputParser.OCCUPANCY.equals(topic)) return;   // P3: crossCheck none reads no occupancy
        ObjectNode cause = Envelope.inputCause(causeKind, Events.inputKind(topic), Events.identity(r));
        Ctx c = new Ctx(s, out, cause, new Envelope.Trigger(topic, r.origin().partition(), r.origin().offset()), null);
        switch (topic) {
            case InputParser.OCCUPANCY: joinedBy(c); occupancy(c, r, admissionW); break;
            case InputParser.SESSIONS: session(c, r); break;
            case InputParser.MESSAGES: if (plc != null) joinedBy(c); message(c, r, admissionW); break;
            default: throw new IllegalArgumentException("not a stage-1 input topic: " + topic);
        }
        for (Disposition d : c.judged)   // what no later input can revise is not remembered
            s.settleDisposition(new Inputs.Origin(d.key().inputTopic(), d.key().inputPartition(), d.key().inputOffset()), d.key().part(), d.body().identity());
    }
    private static void joinedBy(Ctx c) { c.s.joinedCause = c.cause; c.s.joinedTrigger = c.trigger; }

    private static String raw(Inputs.InputRecord r) { return Base64.getEncoder().encodeToString(r.rawValue()); }

    /** S2-S4 for one occupancy delivery. */
    private void occupancy(Ctx c, Inputs.InputRecord r, Long aw) {
        Stage1State s = c.s;
        Inputs.OccupancyEvent o = (Inputs.OccupancyEvent) r.parsed();
        ObjectNode content = ((ObjectNode) r.value()).deepCopy();
        content.remove("recordTime"); content.remove("errorDeclaration"); content.remove("bridgeReceivedAt");
        JsonNode decl = o.errorDeclaration();
        String part = decl == null ? Disposition.Part.EVENT : Disposition.Part.ERROR_DECLARATION;
        ObjectNode identity = Ids.occupancyId(o);
        String idKey = VisitClaim.text(identity), kind = "occupancy";
        String digest = r.payloadDigest().sha256(), rule = r.payloadDigest().rule();

        List<VisitClaim> before = VisitClaim.derive(s, controls.firstWins());
        String refArrival = o.arriving() ? o.eventId() : o.arrivalEventId();
        VisitClaim ref = null;
        for (VisitClaim v : before) if (v.source.equals(o.source()) && v.arrivalEventId.equals(refArrival)) ref = v;

        // S3 admission, against the visit as it stood at the last committed progress (not as earlier inputs of this cut changed it)
        Stage1State.Admitted committed = aw == null ? null : s.admissionVisits.get(o.source() + "\u0000" + refArrival);
        if (aw != null) {
            boolean expired = o.arriving() && decl == null ? aw >= o.eventTime() + H + L
                : committed != null ? aw >= committed.onlineExpiresAt() : aw >= o.eventTime() + H + L;
            if (expired) {
                if (controls.dropLate()) return;   // the drop-late control: the input leaves without its disposition
                c.disposition(r.origin(), part, kind, identity, digest, rule, decl != null ? Disposition.Reason.CORRECTION_BEYOND_HORIZON : Disposition.Reason.BEYOND_HORIZON, null);
                return;
            }
        }
        if (ref != null && !ref.online()) {   // an input for a visit whose online state expired never revives it
            if (controls.dropLate()) return;
            c.disposition(r.origin(), part, kind, identity, digest, rule, decl != null ? Disposition.Reason.CORRECTION_BEYOND_HORIZON : Disposition.Reason.BEYOND_HORIZON, null);
            return;
        }

        Stage1State.OccDelivery nd = new Stage1State.OccDelivery(r.origin(), content, decl, digest, rule, raw(r));
        Stage1State.Occupancy occ = s.deliveries.get(idKey);
        String ct = VisitClaim.text(content), dt = decl == null ? null : VisitClaim.text(decl);
        if (occ != null) {
            boolean differs = false;
            for (Stage1State.OccDelivery d : occ.list) if (!VisitClaim.text(d.content).equals(ct)) differs = true;
            if (differs) {   // (a) identity conflict: every variant
                occ.list.add(nd);
                s.deliveries.touch(idKey);
                for (Stage1State.OccDelivery d : occ.list) {
                    ObjectNode refs = c.quarantine(d.origin, d.raw, Disposition.Reason.IDENTITY_CONFLICT, d.quarantined);
                    d.quarantined = true;
                    c.disposition(d.origin, d.part(), kind, identity, d.payloadDigest, d.digestRule, Disposition.Reason.IDENTITY_CONFLICT, refs);
                }
                recompute(c, s.lastW1, null);
                return;
            }
            for (Stage1State.OccDelivery d : occ.list) {
                String other = d.declaration == null ? null : VisitClaim.text(d.declaration);
                if (Objects.equals(dt, other)) {   // (b) identical redelivery
                    c.disposition(r.origin(), part, kind, identity, digest, rule, Disposition.Reason.IDENTICAL_REDELIVERY, null);
                    return;
                }
            }
            boolean otherDeclaration = false;
            for (Stage1State.OccDelivery d : occ.list) if (d.declaration != null) otherDeclaration = true;
            if (dt != null && otherDeclaration) {   // (d) two different declarations: both correction-conflict
                occ.list.add(nd);
                s.deliveries.touch(idKey);
                for (Stage1State.OccDelivery d : occ.list) {
                    if (d.declaration == null) continue;
                    ObjectNode refs = c.quarantine(d.origin, d.raw, Disposition.Reason.CORRECTION_CONFLICT, d.quarantined);
                    d.quarantined = true;
                    c.disposition(d.origin, d.part(), kind, identity, d.payloadDigest, d.digestRule, Disposition.Reason.CORRECTION_CONFLICT, refs);
                }
                recompute(c, s.lastW1, null);
                return;
            }
        } else occ = new Stage1State.Occupancy(o.source(), o.eventId());
        occ.list.add(nd);   // (c) or a first delivery: accepted
        if (s.deliveries.containsKey(idKey)) s.deliveries.touch(idKey); else s.deliveries.put(idKey, occ);   // stored with its first delivery
        boolean late = committed != null && committed.leave() != null && aw >= committed.leave() + L;   // S4: settled at admission
        c.disposition(r.origin(), part, kind, identity, digest, rule, late ? Disposition.Reason.LATE_AFTER_SETTLEMENT : Disposition.Reason.ACCEPTED, null);
        recompute(c, s.lastW1, null);
    }

    /** S2 for one session event; S8 is read by every recomputation. */
    private void session(Ctx c, Inputs.InputRecord r) {
        Stage1State s = c.s;
        Inputs.SessionEvent ev = (Inputs.SessionEvent) r.parsed();
        ObjectNode identity = Ids.sessionEventId(ev);
        String key = VisitClaim.text(identity), content = VisitClaim.text(ev.payload());
        String digest = r.payloadDigest().sha256(), rule = r.payloadDigest().rule();
        Stage1State.Session x = s.sessions.get(key);
        Stage1State.SessionDelivery nd = new Stage1State.SessionDelivery(r.origin(), ev.payload(), content, digest, rule, raw(r));
        if (x == null) {
            x = new Stage1State.Session(identity, ev.device(), Sessions.sessionKey(ev.edge(), ev.device(), ev.birthPublishTs(), ev.bdSeq()), ev.kind());
            x.list.add(nd);
            s.sessions.put(key, x);
            c.disposition(r.origin(), Disposition.Part.EVENT, "session", identity, digest, rule, Disposition.Reason.ACCEPTED, null);
        } else {
            for (Stage1State.SessionDelivery d : x.list) if (d.content().equals(content)) {
                c.disposition(r.origin(), Disposition.Part.EVENT, "session", identity, digest, rule, Disposition.Reason.IDENTICAL_REDELIVERY, null);
                return;
            }
            x.list.add(nd);
            s.sessions.touch(key);
            for (Stage1State.SessionDelivery d : x.list) {
                String ok = Stage1State.originKey(d.origin());
                ObjectNode refs = c.quarantine(d.origin(), d.raw(), Disposition.Reason.IDENTITY_CONFLICT, s.quarantined.containsKey(ok));
                s.quarantine(ok);
                c.disposition(d.origin(), Disposition.Part.EVENT, "session", identity, d.payloadDigest(), d.digestRule(), Disposition.Reason.IDENTITY_CONFLICT, refs);
            }
        }
        s.numbers.sessionsChanged();
        recompute(c, s.lastW1, null);
    }

    static String valueKey(JsonNode v) {
        if (v.isBoolean()) return "b:" + v.booleanValue();
        if (v.isTextual()) return "s:" + v.textValue();
        double d = v.doubleValue();
        return "d:" + Double.toString(d == 0.0 ? 0.0 : d);
    }
    private static String variantKey(Stage1State.Sample x) { return valueKey(x.value) + "|" + x.status; }
    private static String measurementKey(String device, String metric, long t) { return device + "\u0000" + metric + "\u0000" + t; }
    private boolean acceptedQuality(Long status) { return StatusCodes.good(status) || (StatusCodes.uncertain(status) && propagate); }

    /** S2, S3, S9 admission of one process message: one disposition per member ({@code part member:<metric>}). */
    private void message(Ctx c, Inputs.InputRecord r, Long aw) {
        Stage1State s = c.s;
        Inputs.ProcessMessage m = (Inputs.ProcessMessage) r.parsed();
        if (m.recordKind() != null) {   // S13: the door wrote its disposition; its rows are made at the cut close
            JoiningResults.Joined x = JoiningResults.of(r);
            if (s.joined.containsKey(x.key())) return;
            s.joinedVisits = null; joinedBy(c);
            if (!late(s, x, aw)) { s.joined.put(x.key(), x); return; }
            numbersOf(s, x).late(x);
            s.joinedNumbers.touch(JoiningResults.streamKey(x));
            s.lateJoined.add(new JoiningResults.Late(x, c.cause, c.trigger));
            return;
        }
        String digest = r.payloadDigest().sha256(), rule = r.payloadDigest().rule(), kind = "message";
        String session = Sessions.sessionKey(m.edge(), m.device(), m.birthPublishTs(), m.bdSeq());
        if (Sessions.view(s, s.lastW1).definitionChanged().contains(session)) {
            if (Events.eventTime(r) != null) c.disposition(r.origin(), Disposition.Part.MESSAGE, kind, Ids.messageId(m), digest, rule, Disposition.Reason.DEFINITION_MISMATCH, null);
            return;
        }
        Inputs.SampleNumber number = m.number();
        Sessions.View proven = number == null ? null : view(s, s.lastW1);
        String lifecycles = number == null || plc == null ? null : plc.derive(s).signature;
        if (Events.eventTime(r) == null) {   // refused at the door for having no source time; only its number is read (S12)
            if (number == null) return;
            s.numbers.untimed(m.device(), number.stream(), number.seq(), m.publishTs(), PlcStamped.messageKey(m), session);
            numbered(c, m.device(), proven, lifecycles, new TreeSet<>(), false);
            return;
        }
        JsonNode active = TextNode.valueOf("unknown");
        Optional<MemberCatalog.Resolved> act = catalog.activityOf(m.device());
        if (act.isPresent()) for (Inputs.Member x : m.members())
            if (x.metric().equals(act.get().metric()) && x.value().isBoolean() && acceptedQuality(x.uaStatusCode())) active = BooleanNode.valueOf(x.value().booleanValue());
        for (Inputs.MemberRejection x : m.rejectedMembers()) {
            ObjectNode refs = Json.object();
            if (x.check() != null) refs.put("check", x.check());
            if (x.missingReason() != null) refs.put("missingReason", x.missingReason()).put("missingReasonKnown", x.missingReasonKnown());
            c.disposition(r.origin(), Disposition.Part.member(x.metric()), kind, Ids.sampleId(m, x.metric()), digest, rule, Disposition.Reason.SCHEMA_INVALID, refs);
        }
        String originKey = Stage1State.originKey(r.origin());
        Set<String> touched = new TreeSet<>();
        boolean full = false;
        // P1: the message's snapshot; a new valid one that changes a lifecycle (P2) re-decides every sample of the station
        Stage1State.Snapshot snap = plc == null ? null : plc.snapshot(m, r.origin(), digest, rule, this::acceptedQuality);
        String snapKey = snap == null ? null : PlcStamped.messageKey(m);
        if (snap != null && (s.snapshots.containsKey(snapKey) || (snap.coherent() && snap.sourceTs() != null && aw != null && snap.sourceTs() < aw - H))) snap = null;
        String before = snap != null && snap.valid() ? plc.derive(s).signature : null;
        if (snap != null) s.snapshots.put(snapKey, snap);
        if (before != null && !before.equals(plc.derive(s).signature)) full = true;
        String messageKey = number == null ? null : PlcStamped.messageKey(m);
        for (Inputs.Member x : m.members()) {
            ObjectNode sampleId = Ids.sampleId(m, x.metric());
            String key = VisitClaim.text(sampleId), part = Disposition.Part.member(x.metric());
            String memberKey = valueKey(x.value()) + "|" + x.uaStatusCode() + "|" + x.sourceTs() + "|" + x.serverTs();
            long time = x.sourceTs() != null ? x.sourceTs() : Events.eventTime(r);   // a member without its own time is as old as its message
            boolean replay = aw != null && time < aw - H;
            Stage1State.Sample old = s.samples.get(key);
            if (old != null) {
                if (number != null && old.memberKey.equals(memberKey) && !number.equals(old.number)) {   // the same message came without this number
                    if (old.number == null) { old.number = number; s.samples.touch(key); }
                    if (old.sourceTs != null) {
                        s.numbers.sample(m.device(), number.stream(), number.seq(), Events.eventTime(r), messageKey, session, x.metric(), x.sourceTs());
                        prove(s, s.measurements.get(measurementKey(old.device, old.metric, old.sourceTs)));
                    }
                }
                if (replay && !controls.dropLate()) { c.disposition(r.origin(), part, kind, sampleId, digest, rule, Disposition.Reason.BEYOND_HORIZON, null); continue; }
                if (old.memberKey.equals(memberKey)) { c.disposition(r.origin(), part, kind, sampleId, digest, rule, Disposition.Reason.IDENTICAL_REDELIVERY, null); continue; }
                old.idConflict = true;   // one sampleId, two contents: both identity-conflict, the sample withdrawn
                s.samples.touch(key);
                s.messages.putIfAbsent(originKey, raw(r));
                for (Inputs.Origin o : List.of(old.origin, r.origin())) {
                    String ok = Stage1State.originKey(o);
                    ObjectNode refs = c.quarantine(o, s.messages.get(ok), Disposition.Reason.IDENTITY_CONFLICT, s.quarantined.containsKey(ok));
                    s.quarantine(ok);
                    boolean mine = o.equals(r.origin());
                    c.disposition(o, part, kind, sampleId, mine ? digest : old.payloadDigest, mine ? rule : old.digestRule, Disposition.Reason.IDENTITY_CONFLICT, refs);
                }
                if (old.sourceTs != null) prove(s, s.measurements.get(measurementKey(old.device, old.metric, old.sourceTs)));
                full = true;
                continue;
            }
            if (replay) {   // S3: no row; if it was here before and left the state, its row stays
                if (!controls.dropLate()) c.disposition(r.origin(), part, kind, sampleId, digest, rule, Disposition.Reason.BEYOND_HORIZON, null);   // the drop-late control: not even this
                continue;
            }
            Stage1State.Sample smp = new Stage1State.Sample(sampleId, m.device(), x.metric(), memberKey, x.sourceTs(), x.uaStatusCode(), x.value(), active,
                r.origin(), digest, rule, time, number);
            s.samples.put(key, smp);
            s.leftSamples.remove(key);
            s.messages.putIfAbsent(originKey, raw(r));
            touched.add(key);
            if (x.sourceTs() != null) {
                Stage1State.Measurement meas = s.measurements.computeIfAbsent(measurementKey(m.device(), x.metric(), x.sourceTs()),
                    k -> new Stage1State.Measurement(m.device(), x.metric(), x.sourceTs()));
                Set<String> variants = variants(s, meas);
                meas.sampleKeys.add(key);
                s.measurements.touch(measurementKey(m.device(), x.metric(), x.sourceTs()));
                if (number != null) s.numbers.sample(m.device(), number.stream(), number.seq(), Events.eventTime(r), messageKey, session, x.metric(), x.sourceTs());
                if (!variants.isEmpty() && !(variants.size() == 1 && variants.contains(variantKey(smp)))) {   // measurement conflict
                    for (String k : meas.sampleKeys) {
                        Stage1State.Sample y = s.samples.get(k);
                        if (y.idConflict) continue;
                        String ok = Stage1State.originKey(y.origin);
                        ObjectNode refs = c.quarantine(y.origin, s.messages.get(ok), Disposition.Reason.MEASUREMENT_CONFLICT, s.quarantined.containsKey(ok));
                        s.quarantine(ok);
                        c.disposition(y.origin, Disposition.Part.member(y.metric), kind, y.sampleId, y.payloadDigest, y.digestRule, Disposition.Reason.MEASUREMENT_CONFLICT, refs);
                    }
                    prove(s, meas);
                    full = true;
                    continue;
                }
            }
            c.disposition(r.origin(), part, kind, sampleId, digest, rule, Disposition.Reason.ACCEPTED, null);
        }
        if (number != null) numbered(c, m.device(), proven, lifecycles, touched, full);
        else if (full) recompute(c, s.lastW1, null);
        else if (!touched.isEmpty()) recompute(c, s.lastW1, touched);
    }

    private Sessions.View view(Stage1State s, Long w) { return Sessions.view(s, w, maxMissing, P); }

    /** S12: a sample proves its number only while neither its measurement nor its delivery identity is in conflict. (An identity withdrawn
     *  from a measurement leaves the others without a conflict, so both directions occur.) */
    private void prove(Stage1State s, Stage1State.Measurement meas) {
        if (meas == null) return;
        boolean one = variants(s, meas).size() <= 1;
        for (String k : meas.sampleKeys) {
            Stage1State.Sample y = s.samples.get(k);
            if (y.number == null) continue;
            String message = PlcStamped.messageKey(y.sampleId);
            if (!one || y.idConflict) s.numbers.withdraw(y.device, y.number.stream(), y.number.seq(), message, y.metric);
            else s.numbers.sample(y.device, y.number.stream(), y.number.seq(), y.sourceTs, message, Sessions.sessionKey(y.sampleId.path("edge").textValue(), y.device,
                y.sampleId.path("birthPublishTs").longValue(), y.sampleId.path("bdSeq").longValue()), y.metric, y.sourceTs);
        }
    }

    /** The recomputation after a numbered message. Its number may prove or refute time far from its own samples: the device's samples whose
     *  down state changed and the visits a changed interval overlaps are recomputed with the samples it added. */
    private void numbered(Ctx c, String device, Sessions.View before, String lifecycles, Set<String> touched, boolean full) {
        Stage1State s = c.s;
        if (full || (lifecycles != null && !lifecycles.equals(plc.derive(s).signature))) { recompute(c, s.lastW1, null); return; }
        Sessions.View now = view(s, s.lastW1);
        List<Coverage.Interval> changed = new ArrayList<>(), down = new ArrayList<>();
        difference(before.gaps(device), now.gaps(device), changed);
        difference(now.gaps(device), before.gaps(device), changed);
        for (Coverage.Interval x : before.down(device)) down.addAll(Coverage.subtract(List.of(x), now.down(device)));
        for (Coverage.Interval x : now.down(device)) down.addAll(Coverage.subtract(List.of(x), before.down(device)));
        if (!down.isEmpty()) s.samples.forEach((k, x) -> { if (x.sourceTs != null && x.device.equals(device) && Sessions.inside(down, x.sourceTs)) touched.add(k); });
        if (!touched.isEmpty() || !changed.isEmpty()) recompute(c, s.lastW1, touched, changed);
    }
    /** Adds the intervals of {@code a} that {@code b} does not hold, one for one: S6 counts equal intervals too. */
    private static void difference(List<Coverage.Interval> a, List<Coverage.Interval> b, List<Coverage.Interval> out) {
        List<Coverage.Interval> have = new ArrayList<>(b);
        for (Coverage.Interval x : a) if (!have.remove(x)) out.add(x);
    }

    private static Set<String> variants(Stage1State s, Stage1State.Measurement meas) {
        Set<String> v = new TreeSet<>();
        for (String k : meas.sampleKeys) { Stage1State.Sample y = s.samples.get(k); if (!y.idConflict) v.add(variantKey(y)); }
        return v;
    }

    // ===================================================================================================== timers and cuts

    private void timer(Stage1State s, Events.Timer t, long w, List<Object> out) {
        if (s.lastW1 == null || w > s.lastW1) { s.lastW1 = w; s.touchHead(); }
        if (!s.deadlines.remove(t.deadline(), t.key(), t.purpose())) return;   // cancelled or replaced meanwhile
        ObjectNode cause = Envelope.timerCause(causeKind, t.deadline());
        Ctx c = new Ctx(s, out, cause, null, w);
        if (DeadlineIndex.EXPIRY.equals(t.purpose())) {
            if (plc != null) expirePlc(s, t.key(), w);
            else { recompute(c, w, null); expire(s, t.key(), w); }   // what is fixed is the state at this W1, not at the last one
        }
        recompute(c, w, null);
    }

    /** S3: the expiry timer drops a visit's online state; its work record and the samples it counts stay as they are, and it stays a window
     *  candidate as a frozen summary. Its other samples (in a tolerance, or after J of an open visit) can still go to a later arrival. */
    private void expire(Stage1State s, JsonNode visitRef, long w) {
        String key = VisitClaim.keyOf(visitRef);
        VisitClaim v = null;
        for (VisitClaim x : VisitClaim.derive(s, controls.firstWins())) if (x.key.equals(key) && x.online()) v = x;
        if (v == null) return;
        long enter = v.enter;
        s.expired.put(key, new Stage1State.Expired(v.visitRef, v.unitId, v.enter, v.leave, v.leave == null ? v.attributionEnd : null, v.retracted(), !v.arrivalDeclared && !v.inputConflict, v.onlineExpiresAt(H, L)));
        String arrivalId = v.arrivalEventId, source = v.source;
        dropDeliveries(s, o -> o.source.equals(source) && (o.eventId.equals(arrivalId)
            || o.list.stream().allMatch(d -> !d.arriving() && arrivalId.equals(d.content.path("arrivalEventId").asText()))));
        s.deadlines.cancelAll(visitRef);
        long end = WorkRecord.jEnd(v, w, H);
        s.samples.forEach((k, x) -> {
            if (x.fixed || x.sourceTs == null || x.sourceTs < enter || x.sourceTs >= end) return;
            Stage1State.Measurement m = s.measurements.get(measurementKey(x.device, x.metric, x.sourceTs));
            if (x.row == null || m == null || !key.equals(m.coverageVisit)) return;
            if (!visitRef.equals(x.row.get("attributedTo")) && !"bad-quality".equals(x.row.path("reason").textValue())) return;
            x.fixed = true;
            s.samples.touch(k);
        });
    }

    /** S3 under plc-stamped: the visit's summary is kept so its lifecycle is never rebuilt. Of its samples, those the horizon still admits
     *  stay as they are, so the same message delivered again finds them; the others are dropped. Its snapshots leave by their own age (prunePlc): the equipment may have repeated the visit's IDs until just before the next visit's start. */
    private void expirePlc(Stage1State s, JsonNode visitRef, long w) {
        String key = VisitClaim.keyOf(visitRef);
        VisitClaim v = null;
        for (VisitClaim x : plc.derive(s).visits) if (x.key.equals(key)) v = x;
        if (v == null) return;
        s.expired.put(key, new Stage1State.Expired(v.visitRef, v.unitId, v.enter, v.leave, v.leave == null ? v.attributionEnd : null, v.retracted(), !v.inputConflict, v.onlineExpiresAt(H, L)));
        s.deadlines.cancelAll(visitRef);
        dropSamples(s, w, x -> {
            Stage1State.Measurement m = x.sourceTs == null ? null : s.measurements.get(measurementKey(x.device, x.metric, x.sourceTs));
            if ((x.row == null || !visitRef.equals(x.row.get("attributedTo"))) && (m == null || !key.equals(m.coverageVisit))) return false;
            if (x.row == null || x.time < w - H) return true;
            x.fixed = true;
            s.samples.touch(VisitClaim.text(x.sampleId));
            return false;
        });
    }

    /** S3: the samples leave with what the revision chains know of them, unless the same message would still be admitted at {@code w}: the
     *  row's revision then stays until it is not. */
    private void dropSamples(Stage1State s, long w, java.util.function.Predicate<Stage1State.Sample> drop) {
        List<String> gone = new ArrayList<>();
        s.samples.forEach((k, x) -> { if (drop.test(x)) gone.add(k); });
        for (String k : gone) {
            Stage1State.Sample x = s.samples.remove(k);
            s.settleDisposition(x.origin, Disposition.Part.member(x.metric), x.sampleId);
            if (x.time < w - H) s.sampleRows.forget(s.generation, k); else s.leftSamples.put(k, new Stage1State.LeftSample(x.device, x.time));
            if (x.sourceTs == null) continue;
            String mk = measurementKey(x.device, x.metric, x.sourceTs);
            Stage1State.Measurement m = s.measurements.get(mk);
            if (m != null) { m.sampleKeys.remove(k); s.measurements.touch(mk); if (m.sampleKeys.isEmpty()) s.measurements.remove(mk); }
        }
        if (gone.isEmpty()) return;
        Set<String> live = new HashSet<>();
        s.samples.values().forEach(x -> live.add(Stage1State.originKey(x.origin)));
        s.messages.removeIf((k, raw) -> !live.contains(k));
    }

    /** The occupancy deliveries leave with what the disposition chain knows of them. */
    private static void dropDeliveries(Stage1State s, java.util.function.Predicate<Stage1State.Occupancy> drop) {
        s.deliveries.removeIf((k, o) -> {
            if (!drop.test(o)) return false;
            for (Stage1State.OccDelivery d : o.list)
                s.dispositions.forget(s.generation, new Disposition.Key(s.generation, d.origin.topic(), d.origin.partition(), d.origin.offset(), d.part()).toJson());
            return true;
        });
    }

    private void cutClose(Stage1State s, Events.CutClose cc, List<Object> out) {
        Long admissionBefore = s.admissionW;
        long w = cc.w1();
        s.lastW1 = w;
        ObjectNode cause = Envelope.timerCause(causeKind, w);
        Ctx c = new Ctx(s, out, cause, null, w);
        recompute(c, w, null);
        // a cut may bring records and no time: a row it changes then names its input, as a timer at w would belong to the cut before
        if (!s.joined.isEmpty() || !s.joinedNumbers.isEmpty()) joiningResults(s.joinedCause == null ? c : new Ctx(s, out, s.joinedCause, s.joinedTrigger, w));
        s.joinedCause = null; s.joinedTrigger = null;
        List<VisitClaim> online = new ArrayList<>();
        if (plc == null) for (VisitClaim v : VisitClaim.derive(s, controls.firstWins())) if (v.online()) online.add(v);
        // S3: a sample stays until no admissible arrival can claim it (one is admitted while admissionW < enter + H + L) and no online visit's
        // window contains it. The samples of one measurement have one sourceTs, so they leave together and none forgets another.
        dropSamples(s, w, x -> {
            if (x.sourceTs == null) return true;
            if (x.sourceTs + tolE + H + L > w) return false;
            if (plc != null) {
                Stage1State.Measurement m = s.measurements.get(measurementKey(x.device, x.metric, x.sourceTs));
                JsonNode to = x.row == null ? null : x.row.get("attributedTo");
                return (to == null || to.isNull() || s.expired.containsKey(VisitClaim.keyOf(to)))
                    && (m == null || m.coverageVisit == null || s.expired.containsKey(m.coverageVisit));
            }
            for (VisitClaim v : online) if (x.sourceTs >= v.enter - tolE && (v.windowUpper(tolL) == null || x.sourceTs < v.windowUpper(tolL))) return false;
            return true;
        });
        s.leftSamples.removeIf((k, x) -> {
            if (x.time() >= w - H) return false;
            s.sampleRows.forget(s.generation, k);
            return true;
        });
        if (plc != null) prunePlc(s, w);
        pruneNumbers(s, w);
        List<Progress.BarrierRef> refs = new ArrayList<>();
        for (JsonNode b : cc.barrierRefs())
            refs.add(new Progress.BarrierRef(Json.safeLong(b.get("cutId"), "barrierRefs.cutId", Json.NON_NEGATIVE),
                new Progress.Origin(Json.text(b.path("origin"), "topic"), (int) Json.safeLong(b.path("origin").get("partition"), "barrierRefs.origin.partition", 0, Integer.MAX_VALUE)),
                Json.safeLong(b.get("throughOffset"), "barrierRefs.throughOffset", Json.THROUGH)));
        Map<String, Stage1State.Admitted> admitted = new HashMap<>();
        for (VisitClaim v : VisitClaim.derive(s, controls.firstWins())) admitted.put(v.source + "\u0000" + v.arrivalEventId, new Stage1State.Admitted(v.leave, v.onlineExpiresAt(H, L)));
        s.admissionVisits.removeIf((k, x) -> !admitted.containsKey(k));   // replaced as a whole; an unchanged visit is not rewritten
        admitted.forEach(s.admissionVisits::put);
        Progress.InitEvidence init = s.pendingInit;
        s.pendingInit = null;
        out.add(new Progress.Stage1(s.generation, s.station, cc.cutId(), 0, w, admissionBefore, refs, cc.restartEpoch(), cc.recoveryRef(), cc.mergedCutIds(), init));
        out.add(new Progress.Ledger(s.generation, 1, s.partition, s.station, cc.cutId(), 0, refs, cc.mergedCutIds(), cc.restartEpoch(), cc.recoveryRef(), init));
        s.admissionW = w;
        s.progressCount++;
        s.touchHead();
    }

    /** S13 at the cut close: the station's joining rows, when a record came or a visit changed since the last time. An expired visit still
     *  takes its results. */
    private void joiningResults(Ctx c) {
        Stage1State s = c.s;
        List<JoiningResults.Visit> visits = new ArrayList<>();
        StringBuilder sig = new StringBuilder();
        if (plc != null) for (Stage1State.Expired x : s.expired.values())
            visits.add(new JoiningResults.Visit(x.visitRef(), x.unitId(), x.enter() - tolE, x.leave() != null ? Long.valueOf(x.leave() + tolL) : x.attributionEnd(), x.retracted()));
        for (VisitClaim v : plc != null ? plc.derive(s).visits : VisitClaim.derive(s, controls.firstWins()))
            visits.add(new JoiningResults.Visit(v.visitRef, v.unitId, v.enter - tolE, v.windowUpper(tolL), v.retracted()));
        for (JoiningResults.Visit v : visits) sig.append(v).append('\n');
        boolean changed = !sig.toString().equals(s.joinedVisits);
        if (changed) for (JoiningResults.Out x : JoiningResults.rows(s.joined.values(), visits)) c.row(JOINING_RESULTS, x.key(), x.body(), s.joiningRows);
        if (settleJoined(s, c.eventTimeAt) || changed)
            for (JoiningResults.Out x : JoiningResults.coverage(s.joined.values(), s.joinedNumbers.values())) c.row(JOINING_RESULTS, x.key(), x.body(), s.joiningRows);
        s.joinedVisits = sig.toString();
        for (JoiningResults.Late l : s.lateJoined) {   // after the rows of the kept records: a late one never replaces a row
            JoiningResults.Out x = JoiningResults.late(l.record());
            if (x != null && !s.joiningRows.has(s.generation, x.key())) new Ctx(s, c.out, l.cause(), l.trigger(), c.eventTimeAt).row(JOINING_RESULTS, x.key(), x.body(), s.joiningRows);
        }
        s.lateJoined.clear();
    }

    /** S13: no arrival that is still admitted can hold this time, as for a sample (S3). */
    private boolean aged(JoiningResults.Joined x, long w) { return x.last() + tolE + H + L <= w; }

    /** S13: a record that comes after its time, or whose number or result has settled, changes nothing any more. */
    private boolean late(Stage1State s, JoiningResults.Joined x, Long aw) {
        if (aw != null && aged(x, aw)) return true;
        JoiningResults.Numbers n = s.joinedNumbers.get(JoiningResults.streamKey(x));
        if (n != null && n.settled.contains(x.seq())) return true;
        if (!x.kind().equals(JoiningResults.RESULT) || x.resultId() == null || !s.joiningRows.has(s.generation, JoiningResults.resultKey(x))) return false;
        for (JoiningResults.Joined y : s.joined.values())   // a result with a row and no kept record has settled
            if (y.kind().equals(JoiningResults.RESULT) && x.resultId().equals(y.resultId()) && x.device().equals(y.device()) && x.edge().equals(y.edge()) && x.group().equals(y.group())) return false;
        return true;
    }
    private static JoiningResults.Numbers numbersOf(Stage1State s, JoiningResults.Joined x) {
        String k = JoiningResults.streamKey(x);
        JoiningResults.Numbers n = s.joinedNumbers.get(k);
        if (n == null) s.joinedNumbers.put(k, n = JoiningResults.Numbers.of(x));
        return n;
    }

    /** S13 at the cut close, after the rows of the kept records: records past their time that no online visit's window contains leave with
     *  their companions ({@link JoiningResults#settled}); their rows stay, and of them only the numbers. True when any left. */
    private boolean settleJoined(Stage1State s, long w) {
        boolean any = false;
        for (JoiningResults.Joined x : s.joined.values()) if (aged(x, w)) { any = true; break; }
        if (!any) return false;
        List<JoiningResults.Visit> online = new ArrayList<>();
        for (VisitClaim v : plc != null ? plc.derive(s).visits : VisitClaim.derive(s, controls.firstWins()))
            if (v.online()) online.add(new JoiningResults.Visit(v.visitRef, v.unitId, v.enter - tolE, v.windowUpper(tolL), v.retracted()));
        List<JoiningResults.Joined> gone = JoiningResults.settled(s.joined.values(), x -> {
            Long t = x.happened();
            return aged(x, w) && (t == null || online.stream().noneMatch(v -> v.touches(t)));
        });
        Map<List<Object>, List<JoiningResults.Joined>> numbers = new LinkedHashMap<>();
        for (JoiningResults.Joined x : gone) { numbers.computeIfAbsent(List.of(JoiningResults.streamKey(x), x.seq()), k -> new ArrayList<>()).add(x); s.joined.remove(x.key()); }
        for (List<JoiningResults.Joined> claims : numbers.values()) {
            numbersOf(s, claims.get(0)).settle(claims);
            s.joinedNumbers.touch(JoiningResults.streamKey(claims.get(0)));
        }
        return !gone.isEmpty();
    }

    /** Under plc-stamped, at the cut close: snapshots that no online visit reads and no visit still to come can need as its start's witness (P4) leave with their unclaimed samples (same bound), and the
     *  occupancy read for the cross-check leaves at its onlineExpiresAt (no summary: only an online occupant can mark a sample). */
    private void prunePlc(Stage1State s, long w) {
        Set<String> online = new HashSet<>();
        for (VisitClaim v : plc.derive(s).visits) online.add(v.visitRef.path("visitId").asText());
        for (Stage1State.Snapshot gone : s.snapshots.removeIf(x -> (x.visitId() == null || !online.contains(x.visitId())) && x.sourceTs() != null && x.sourceTs() + H + Math.max(tolE + L, plc.witnessMs()) <= w, plc.witnesses(s)))
            gone.identitySamples().fields().forEachRemaining(e -> s.settleDisposition(gone.origin(), Disposition.Part.member(e.getKey()), e.getValue()));
        if (!plc.crossCheck) return;
        Set<String> gone = new HashSet<>();
        for (VisitClaim v : VisitClaim.derive(s, controls.firstWins())) if (v.online() && v.onlineExpiresAt(H, L) <= w) gone.add(v.source + "\u0000" + v.arrivalEventId);
        Set<String> arrivals = new HashSet<>();
        s.deliveries.values().forEach(o -> { if (o.hasArrivingVariant()) arrivals.add(o.source + "\u0000" + o.eventId); });
        dropDeliveries(s, o -> {
            if (gone.contains(o.source + "\u0000" + o.eventId)) return true;
            for (Stage1State.OccDelivery d : o.list) {
                if (d.arriving()) return false;
                String a = o.source + "\u0000" + d.content.path("arrivalEventId").asText();
                if (gone.contains(a)) continue;
                if (arrivals.contains(a) || Json.safeLong(d.content.get("eventTime"), "eventTime", Json.NON_NEGATIVE) + H + L > w) return false;
            }
            return true;
        });
    }

    /** S12: a number stays while a visit that is online, or can still arrive, may read what it proves, start witness included. */
    private void pruneNumbers(Stage1State s, long w) {
        if (s.numbers.isEmpty()) return;
        long from = w - tolE - H - L;
        for (VisitClaim v : plc == null ? VisitClaim.derive(s, controls.firstWins()) : plc.derive(s).visits) if (v.online()) from = Math.min(from, v.enter - tolE);
        s.numbers.prune(from - (maxMissing + 1) * P, maxMissing, P);
    }

    // ===================================================================================================== recomputation

    /** Recomputes sample rows and work record bodies and emits those whose digest changed. {@code scope}: the sample keys a message added
     *  (only they and the visits whose J contains them can change), or null for everything (then the deadlines are re-registered). */
    private void recompute(Ctx c, Long w, Set<String> scope) { recompute(c, w, scope, List.of()); }

    /** {@code changed}: with a scope, the gap intervals that changed; the visits they overlap are recomputed too. */
    private void recompute(Ctx c, Long w, Set<String> scope, List<Coverage.Interval> changed) {
        Stage1State s = c.s;
        PlcStamped.Frame frame = plc == null ? null : plc.derive(s);
        List<VisitClaim> visits = frame == null ? VisitClaim.derive(s, controls.firstWins()) : frame.visits;
        Attribution att = frame == null ? new Attribution(visits, tolE, tolL) : null;
        List<VisitClaim> occupants = frame != null && plc.crossCheck ? VisitClaim.derive(s, controls.firstWins()) : List.of();
        if (frame != null) identityConflicts(c, frame);
        Sessions.View view = view(s, w);
        Collection<String> keys = scope == null ? new ArrayList<>(s.samples.keySet()) : scope;
        Set<String> affected = scope == null ? null : new HashSet<>();
        if (affected != null) for (Coverage.Interval x : changed) for (VisitClaim v : visits) if (v.online() && x.overlaps(v.enter, WorkRecord.jEnd(v, w, H))) affected.add(v.key);
        Map<String, SampleRow.Outcome> outcomes = new HashMap<>();
        Set<String> measured = new TreeSet<>();
        for (String k : keys) {
            Stage1State.Sample x = s.samples.get(k);
            if (x.fixed) continue;
            SampleRow.Outcome o = classify(s, x, att, frame, occupants, view);
            Stage1State.Sample counted = x.sourceTs == null || o.state().equals(SampleRow.QUARANTINED) ? null : fixed(s, x);
            if (counted != null) {   // S2: another delivery of an observation that an expired visit counts belongs where that one does
                JsonNode to = counted.row.get("attributedTo");
                o = new SampleRow.Outcome(counted.row.get("state").textValue(), counted.row.path("reason").textValue(), to.isNull() ? null : ((ObjectNode) to).deepCopy(), null);
            }
            outcomes.put(k, o);
            if (x.sourceTs != null) {
                String mk = measurementKey(x.device, x.metric, x.sourceTs);
                if (s.measurements.containsKey(mk)) measured.add(mk);
                if (affected != null) {
                    if (!view.unknown(x.device).isEmpty()) affected = null;
                    else for (VisitClaim v : visits) if (v.online() && x.sourceTs >= v.enter && x.sourceTs < WorkRecord.jEnd(v, w, H)) affected.add(v.key);
                }
            }
            ObjectNode row = SampleRow.body(x.sourceTs, o, x.active);
            if (!row.equals(x.row)) { c.row(SAMPLES, x.sampleId, row, s.sampleRows); x.row = row; s.samples.touch(k); }
        }
        // S2, S6: an observation delivered more than once is one observation; it counts for the visit any of its samples counts for, so a
        // later delivery that contributes nothing (an incoherent snapshot, say) does not take an earlier delivery's contribution away
        for (String mk : measured) {
            Stage1State.Measurement m = s.measurements.get(mk);
            String visit = null;
            boolean usable = false;
            if (fixed(s, m) != null) continue;   // counted by an expired visit, and for no other
            for (String k : m.sampleKeys) {
                Stage1State.Sample y = s.samples.get(k);
                if (y.idConflict) continue;
                usable = true;
                SampleRow.Outcome o = outcomes.computeIfAbsent(k, z -> classify(s, y, att, frame, occupants, view));
                if (o.coverageVisit() != null) { visit = o.coverageVisit(); break; }
            }
            if (usable && !Objects.equals(m.coverageVisit, visit)) { m.coverageVisit = visit; s.measurements.touch(mk); }
        }
        for (VisitClaim v : visits) {
            if (!v.online() || (affected != null && !affected.contains(v.key))) continue;
            c.row(WORK_RECORDS, v.visitRef, WorkRecord.build(this, v, w, view, observations(s, v.key)), s.workRecords);
        }
        if (scope == null) for (VisitClaim v : visits) if (v.online()) register(s, v, w);
    }

    /** The sample of a measurement that the work record of an expired visit counts (S3), or null. */
    private static Stage1State.Sample fixed(Stage1State s, Stage1State.Measurement m) {
        for (String k : m.sampleKeys) { Stage1State.Sample y = s.samples.get(k); if (y.fixed) return y; }
        return null;
    }
    private static Stage1State.Sample fixed(Stage1State s, Stage1State.Sample x) {
        Stage1State.Measurement m = s.measurements.get(measurementKey(x.device, x.metric, x.sourceTs));
        return m == null ? null : fixed(s, m);
    }

    /** P2: the same VisitId with another UnitId gives every identity sample of that visit's snapshots {@code conflict identity-conflict}
     *  (a new disposition revision when it was accepted), with the message's raw bytes in the quarantine. */
    private void identityConflicts(Ctx c, PlcStamped.Frame frame) {
        Stage1State s = c.s;
        for (List<Stage1State.Snapshot> l : frame.conflicting.values()) for (Stage1State.Snapshot x : l) {
            String ok = Stage1State.originKey(x.origin());
            ObjectNode refs = c.quarantine(x.origin(), s.messages.get(ok), Disposition.Reason.IDENTITY_CONFLICT, s.quarantined.containsKey(ok));
            if (s.messages.containsKey(ok)) s.quarantine(ok);
            for (Iterator<Map.Entry<String, JsonNode>> it = x.identitySamples().fields(); it.hasNext();) {
                Map.Entry<String, JsonNode> e = it.next();
                c.disposition(x.origin(), Disposition.Part.member(e.getKey()), "message", e.getValue(), x.payloadDigest(), x.digestRule(), Disposition.Reason.IDENTITY_CONFLICT, refs);
            }
        }
    }

    private void register(Stage1State s, VisitClaim v, Long w) {
        if (v.leave != null && (w == null || v.leave + L > w)) s.deadlines.register(v.leave + L, v.visitRef, DeadlineIndex.SETTLE);
        else s.deadlines.cancel(v.visitRef, DeadlineIndex.SETTLE);
        if (v.leave == null && (w == null || v.enter + H > w)) s.deadlines.register(v.enter + H, v.visitRef, DeadlineIndex.MISSING_DEPARTURE);
        else s.deadlines.cancel(v.visitRef, DeadlineIndex.MISSING_DEPARTURE);
        s.deadlines.register(v.onlineExpiresAt(H, L), v.visitRef, DeadlineIndex.EXPIRY);
    }

    /** The coverage observations of one visit: usable measurements (one variant, finite) whose quality-blind candidate is the visit. */
    private List<WorkRecord.Observation> observations(Stage1State s, String visitKey) {
        List<WorkRecord.Observation> l = new ArrayList<>();
        for (Stage1State.Measurement m : s.measurements.values()) {
            if (!visitKey.equals(m.coverageVisit)) continue;
            Stage1State.Sample x = null;
            for (String k : m.sampleKeys) { Stage1State.Sample y = s.samples.get(k); if (!y.idConflict) { x = y; break; } }
            if (x == null) continue;
            l.add(new WorkRecord.Observation(m.device, m.metric, m.sourceTs, x.value, x.status, StatusCodes.bad(x.status), acceptedQuality(x.status)));
        }
        return l;
    }

    /** S9 in order: no sourceTs, conflict, (plc-stamped: incoherent snapshot), non-finite, quality, session, then the window rule, or
     *  under plc-stamped the equipment's lifecycle spans (P3) with the cross-check diagnostic. */
    private SampleRow.Outcome classify(Stage1State s, Stage1State.Sample x, Attribution att, PlcStamped.Frame frame, List<VisitClaim> occupants, Sessions.View view) {
        if (x.sourceTs == null) return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "no-source-timestamp");
        if (x.idConflict) return SampleRow.Outcome.of(SampleRow.QUARANTINED, "measurement-conflict");
        Stage1State.Measurement m = s.measurements.get(measurementKey(x.device, x.metric, x.sourceTs));
        if (m != null && variants(s, m).size() > 1) return SampleRow.Outcome.of(SampleRow.QUARANTINED, "measurement-conflict");
        if (frame != null) {
            Stage1State.Snapshot snap = frame.snapshotOf(x);
            if (snap != null && !snap.coherent()) return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "incoherent-snapshot");
        }
        if (!x.finite()) return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "non-finite");
        long t = x.sourceTs;
        Attribution.Candidate cand = frame != null ? frame.candidate(x.device, t) : att.candidate(t);
        String blind = cand.kind() == Attribution.Kind.ATTRIBUTED ? cand.visit().key : null;
        if (StatusCodes.bad(x.status) || (StatusCodes.uncertain(x.status) && !propagate)) return new SampleRow.Outcome(SampleRow.UNATTRIBUTED, "bad-quality", null, blind);
        if (Sessions.inside(view.down(x.device), t)) return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "outside-session");
        if (Sessions.inside(view.unknown(x.device), t)) return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "session-ambiguous");
        switch (cand.kind()) {
            case ATTRIBUTED: {
                String reason = frame != null && PlcStamped.Frame.mismatch(cand.visit(), t, occupants) ? "identity-mismatch" : null;
                return new SampleRow.Outcome(SampleRow.ATTRIBUTED, reason, cand.visit().visitRef.deepCopy(), blind);
            }
            case AMBIGUOUS: return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "ambiguous");
            default: return SampleRow.Outcome.of(SampleRow.UNATTRIBUTED, "no-occupancy");
        }
    }
}
