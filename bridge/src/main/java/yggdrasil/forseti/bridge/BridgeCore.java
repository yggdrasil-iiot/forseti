package yggdrasil.forseti.bridge;

import java.math.BigInteger;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.eclipse.tahu.message.model.MetricDataType;

/**
 * The transport-free core of the bridge: one call per MQTT frame, in arrival order, returning what to write. It decodes Sparkplug B,
 * writes one process message per DDATA (Decision 13), and keeps the session state of Decision 10 per edge, fanned out per device. It
 * holds no business logic: no attribution, no quality judgement, no time correction; the core reads what it writes.
 *
 * <p>Per edge it keeps the connections it has seen. A connection is a run of births with no assigned death between them; a rebirth
 * (an NBIRTH with the same {@code bdSeq} after an observed NCMD Rebirth) replaces the earlier birth within its connection. A session is
 * identified by the NBIRTH payload timestamp ({@code birthPublishTs}) because Muninn restarts {@code bdSeq} at 0 in every process. The
 * edge's {@code seq} restarts at 0 at every NBIRTH, a DBIRTH consumes {@code seq} 1, and both wrap at 255.
 *
 * <p>An NDEATH timestamp is never a time of death: Muninn builds the Will at connect, before the birth, and a stop-NDEATH after it.
 * While the edge's connection boundary can be established, an NDEATH is assigned among the unended connections of the same edge with
 * the same {@code bdSeq}: (i) the latest whose latest birth is at or before the death's timestamp (stop path); (ii) otherwise the
 * connection of the first birth after it (Will path); (iii) otherwise {@code session-ambiguous}. The boundary cannot be established
 * (spec Decision 10) while a missing NBIRTH is signalled (data without a birth, a DBIRTH repeated without an NBIRTH, a {@code seq}
 * returning to 0 without an NBIRTH), while two unended connections have births out of arrival order, or when another connection's
 * birth has the death's millisecond; every death is then {@code session-ambiguous}. A death closing the latest connection is
 * {@code session-down}; one closing an earlier connection is {@code stale-death} and leaves the current session open. The devices of that
 * earlier connection have their {@code session-down} by then: the NBIRTH of another connection writes it, so the break
 * is on record also when the death comes late or never.
 *
 * <p>Data of a connection whose NBIRTH the bridge never observed is never written as a process message (plan D4): it goes to the
 * dead-letter, and the edge's next NDEATH yields the birthless {@code session-ambiguous} once per device that data named, or nothing.
 *
 * <p>A device registered for Q-wire event v2 (joining results, a draft) sends records of events, not samples. The bridge checks what each
 * message shows by itself ({@link JoiningRecord}) and writes its kind and group with it. Such records of a device that is not registered
 * are dead-lettered, so none reaches the engine as a sample before someone has registered the device.
 *
 * <p>Muninn's session contract (docs/contracts/upstream/q-wire-session.md): a DDEATH ends its device at once, at the payload's time
 * (SB19), and the device comes back under a later NBIRTH only. The birth number is not required (SB18). Where a message carries one, it
 * says first which birth the message belongs to (SB24): one of an earlier birth never changes the current session. It is a record or an
 * end of its own birth while the bridge still holds that birth, and {@code earlier-birth} on the dead-letter otherwise; one of a birth
 * whose NBIRTH has not arrived is handled as a missing NBIRTH.
 *
 * <p>A device belongs to the birth it last came up under, whatever births its connection had since. Every end of it carries that birth and
 * the last seq it took there. A device that did not come back under the latest birth has no part in that birth's gaps, and it ends with the
 * next NBIRTH or with its connection.
 */
public final class BridgeCore {
    public static final String SEQ_GAP = "seq-gap", SESSION_DOWN = "session-down", SESSION_UP = "session-up", STALE_DEATH = "stale-death",
        SESSION_AMBIGUOUS = "session-ambiguous", DEFINITION_CHANGED = "definition-changed";

    /** Dead-letter reasons; every dead-lettered frame is dead-lettered exactly once. */
    public static final String MALFORMED = "malformed", ALIAS_ONLY = "alias-only", BIRTHLESS = "birthless", MISSING_BIRTH = "missing-birth",
        NO_DEVICE = "no-device", MALFORMED_SAMPLE = "malformed-sample-number", UNSUPPORTED_TYPE = "unsupported-message-type", REPEAT_DEATH = "repeat-death",
        MALFORMED_JOINING = "malformed-joining-record", UNREGISTERED_JOINING = "unregistered-joining-device",
        DEVICE_DEAD = "device-dead", EARLIER_BIRTH = "earlier-birth";

    private static final int SEQ_MOD = 256;
    /** How many births before the latest one the bridge holds. A message that more NBIRTHs than this overtook is not a record any more. */
    private static final int EARLIER_BIRTHS = 2;
    /** How many closed losses of a birth are kept apart for {@link #unannounced}; the two oldest become one beyond it. */
    static final int LOSSES = 64;
    /** How long a Rebirth request explains the next NBIRTH, by the receipt times of the two frames. */
    static final long REQUEST_MS = 5_000;

    private final Map<String, String> pins;
    private final Set<String> joining;
    private final Map<String, Edge> edges = new HashMap<>();
    private final Set<Emitted> nextBirthEnds = Collections.newSetFromMap(new IdentityHashMap<>());   // of the last frame
    private final Set<String> unpinned = new TreeSet<>();
    private long brokenOrigins, lateRebirths, otherStreams;
    /** Identity of every born stale-death and session-ambiguous emitted, to the payload digest of the death that made it. */
    private final Map<String, String> deaths = new HashMap<>();

    /** @param pins pinned {@code definitionSha256} per device (the generation pin); a device without a pin is not compared. */
    public BridgeCore(Map<String, String> pins) { this(pins, Set.of()); }

    /** @param joining the devices registered for Q-wire event v2: every DDATA of theirs is checked as a joining record */
    public BridgeCore(Map<String, String> pins, Set<String> joining) {
        this.pins = Map.copyOf(pins);
        this.joining = Set.copyOf(joining);
    }

    /** Devices that came up in this run without a pin (recorded in the run record when the bridge runs without a routing manifest). */
    public Set<String> unpinnedSeen() { return Set.copyOf(unpinned); }

    /** Metrics whose {@code timestamp_origin} was broken (Q-wire v3, W28); each was read as a metric without a source timestamp. */
    public long brokenTimestampOrigins() { return brokenOrigins; }
    /** Births of the same connection that came more than {@link #REQUEST_MS} after a Rebirth request: whether answers come later than it allows. */
    public long lateRebirths() { return lateRebirths; }
    /** DATA that carried the number of another stream than the latest birth and was read as one of the latest birth (SB24 d). */
    public long otherStreams() { return otherStreams; }

    /** A seq-gap whose following message carried no valid event time: it waits for the next one, which gives its {@code to}. */
    private record PendingGap(Birth birth, long atSeq, long missing, long from, List<String> devices) {}

    /** A loss of a birth, for a device that shows only later that it was up by then; {@code to} is null while the gap waits for its end. */
    private record Loss(long atSeq, long missing, long from, Long to) {
        /** Both losses and the time between them, for the later one's seq. */
        static Loss join(Loss a, Loss b) {
            return new Loss(b.atSeq, a.missing + b.missing, Math.min(Math.min(a.from, a.to), Math.min(b.from, b.to)), Math.max(Math.max(a.from, a.to), Math.max(b.from, b.to)));
        }
    }

    /** A device of a connection that nothing has ended: the birth it last came up under (its timestamp, and its place among the edge's
     *  births, since two can share a millisecond), the last seq it took there, and the event time of its last message there that had one. */
    private static final class Member {
        final long order, birth;
        long seq;
        Long time;
        Member(Birth b, long seq) { order = b.order; birth = b.ts; this.seq = seq; }
        boolean of(Birth b) { return order == b.order; }
        /** Its last observation, or its birth when it had none. */
        long lastObservation() { return time != null ? time : birth; }
    }

    /** An NCMD Rebirth the bridge observed, for the connection that was open then. */
    private record Request(Connection connection, long receivedAt) {}

    /** A connection: one MQTT session of the edge, from its first observed birth to its assigned death. */
    private static final class Connection {
        final long bdSeq;
        final List<Long> births = new ArrayList<>();
        boolean strictAfter;      // opened by a second NBIRTH with the same bdSeq: a death closes it only by (i) with a later timestamp
        boolean ended;
        boolean unseen;           // ended without its own death, which, if it still comes, is already covered
        final Map<String, Member> devices = new LinkedHashMap<>();       // its devices that no death has ended and that are not missing under a later birth
        final List<PendingGap> pending = new ArrayList<>();
        Long lastEventTime;       // event time of the last received telemetry message (DBIRTH or DDATA) of the connection that had one
        long lastPublish = Long.MIN_VALUE;   // the largest payload time of its messages: no later birth of the edge is before it while its clock runs forward
        Connection(long bdSeq) { this.bdSeq = bdSeq; }
        void published(Long ts) { if (ts != null) lastPublish = Math.max(lastPublish, ts); }
        long latestBirth() { return births.get(births.size() - 1); }
        long firstBirth() { return births.get(0); }
        long maxBirth() { long m = Long.MIN_VALUE; for (long b : births) m = Math.max(m, b); return m; }
        void close() { ended = true; pending.clear(); }
        /** The last observation of the connection, or its birth when it had none. */
        long lastObservation() { return lastEventTime != null ? lastEventTime : latestBirth(); }
        /** Where its end starts: the last observation, but not after its last message. An observation is a source time; an end that starts
         *  after the next birth, by a source clock that runs ahead, would stay open past that birth. */
        long end() { return Math.min(lastObservation(), lastPublish); }
    }

    /** One observed NBIRTH and what the bridge knows of it. */
    private static final class Birth {
        final Connection connection;
        final long order;                                      // its place among the edge's births
        final long ts;
        final String definitionSha256;
        final boolean rebirth;                                 // it followed an NCMD Rebirth the bridge observed
        final BirthNumber number;                              // null when the NBIRTH carried none
        final Set<String> born = new LinkedHashSet<>();        // devices that came up under it
        final Set<String> joining = new HashSet<>();           // devices whose DBIRTH under it carries record_kind
        final Map<String, Long> dead = new HashMap<>();        // devices a DDEATH of it ended, and the seq of that DDEATH
        final Map<String, End> ends = new HashMap<>();         // the last session-down of each device, for a late DDEATH; not one that the NBIRTH of another connection wrote
        long expectedSeq = 1;
        final List<Loss> losses = new ArrayList<>();           // every loss under it, the oldest first
        long lastObservation;                                  // of its connection when the next birth came
        boolean died;                                          // ended by its own NDEATH: what still names it was sent before
        Birth(Connection c, long order, long ts, String sha, boolean rebirth, BirthNumber number) { connection = c; this.order = order; this.ts = ts; definitionSha256 = sha; this.rebirth = rebirth; this.number = number; }
        boolean names(BirthNumber n) { return number != null && number.equals(n); }
        /** Whether a message of a dead device was sent before its DDEATH. Only the seq says so: up to half its range before the death.
         *  Neither the same seq nor exactly half the range away can be told, so neither counts as before. */
        boolean beforeDeath(String device, long seq) { return dead.containsKey(device) && Math.floorMod(seq - dead.get(device), SEQ_MOD) > SEQ_MOD / 2; }
    }

    private record End(long from, long atSeq) {}

    /** Data of the edge while no observed birth covers it (plan D4): the devices its DDATA named and each one's last seq, and the
     *  dead-letter reason of its frames ({@code missing-birth} after a signal inside a born connection, {@code birthless} otherwise). */
    private static final class Birthless {
        final Map<String, Long> deviceSeq = new LinkedHashMap<>();
        final Map<String, long[]> written = new HashMap<>();   // the first and last source time of what was still written of a device
        final Map<String, Long> writtenSeq = new HashMap<>();  // and the last seq of the device then
        long ahead;               // how far the seq of the latest birth was seen past the expected one
        final String reason;
        Birthless(String reason) { this.reason = reason; }
        /** The later of two seqs in their cycle. */
        static long last(long a, long b) { return Math.floorMod(b - a, SEQ_MOD) < SEQ_MOD / 2 ? b : a; }
        /** The last seq of a device of the open connection: before the signal, or written since. */
        long lastSeq(String device, Member m) { return writtenSeq.getOrDefault(device, m.seq); }
        void saw(long seq, long expected) { long n = Math.floorMod(seq - expected, SEQ_MOD); if (n < SEQ_MOD / 2) ahead = Math.max(ahead, n); }
        /** @param up the device in the open connection, or null when it has ended there */
        void wrote(String device, Member up, long seq, List<Emitted.Member> members) {
            if (up != null) writtenSeq.put(device, last(lastSeq(device, up), seq));   // one by one: the cycle orders only what is near
            for (Emitted.Member m : members) if (m.sourceTs() != null)
                written.merge(device, new long[]{m.sourceTs(), m.sourceTs()}, (a, b) -> new long[]{Math.min(a[0], b[0]), Math.max(a[1], b[1])});
        }
    }

    private static final class Edge {
        final String id;
        Edge(String id) { this.id = id; }
        final List<Connection> connections = new ArrayList<>();
        Connection current;       // the connection of the latest observed birth
        Birthless birthless;      // non-null while a missing NBIRTH is signalled or no birth covers the data, until an NBIRTH or death
        Birth birth;              // the latest observed birth
        final Map<String, Birth> lastUp = new HashMap<>();      // the birth each device last came up under, whether or not it has ended since
        final Deque<Birth> earlier = new ArrayDeque<>();        // the births before it, the latest first, at most EARLIER_BIRTHS
        final Set<String> waiting = new HashSet<>();            // devices a DDEATH ended and that have not come back since
        BirthNumber awaited;     // the largest number seen of a birth whose NBIRTH has not arrived
        final Map<String, End> awaitedDeaths = new LinkedHashMap<>();   // the devices a DDEATH of that birth ended, its time and seq
        Request request;          // the last one seen while the current connection was open, until something ends it
        long births;              // how many NBIRTHs opened a birth
        Long latestBirthTs;
        Long maxEventTime;        // the largest valid telemetry event time the bridge holds for the edge
        boolean covered() { return current != null && !current.ended && birthless == null; }
        /** Whether an NBIRTH received at {@code at} follows a request: of the connection that is still open, and not too long ago. */
        boolean requested(long at) { return request != null && request.connection() == current && !current.ended && at - request.receivedAt() <= REQUEST_MS; }
        boolean isCurrent(BirthNumber n) { return birth != null && birth.names(n); }
        /** Whether the number names a birth before the latest one (SB24 b). Two streams have no order. */
        boolean isEarlier(BirthNumber n) {
            if (n == null || birth == null || isCurrent(n)) return false;
            if (birth.number != null && birth.number.after(n)) return true;
            for (Birth b : earlier) if (b.names(n) || (b.number != null && b.number.after(n))) return true;
            return false;
        }
        /** Whether the number names a birth after the latest one, in its stream (SB24 c). */
        boolean isNotSeenYet(BirthNumber n) { return n != null && birth != null && n.after(birth.number); }
        /** The birth a message names, when the current session's state is not its own and the bridge still holds it: an earlier one, or the
         *  latest one after its own NDEATH, after a message of a later birth, or while a missing NBIRTH is signalled and its connection is
         *  open. Null otherwise. */
        Birth over(BirthNumber n) {
            if (isCurrent(n)) return birth.died || awaited != null || (birthless != null && !current.ended) ? birth : null;
            for (Birth b : earlier) if (b.names(n)) return b;
            return null;
        }
        /** The birth a device last came up under, while the bridge still holds it. */
        Birth held(Member m) {
            if (birth != null && m.of(birth)) return birth;
            for (Birth b : earlier) if (m.of(b)) return b;
            return null;
        }
        /** Two unended connections whose births are out of arrival order: an earlier-arrived one has a birth after a later one's. */
        boolean birthsBackwards() {
            List<Connection> open = new ArrayList<>();
            for (Connection c : connections) if (!c.ended) open.add(c);
            for (int i = 0; i < open.size(); i++)
                for (int j = i + 1; j < open.size(); j++) if (open.get(i).maxBirth() > open.get(j).firstBirth()) return true;
            return false;
        }
    }

    /** A session that nothing has ended, and where its end would start if it ended now. */
    record Open(String edge, String device, long birth, long bdSeq, long atSeq, long from) {}

    /** A gap of an open session that waits for its end. With {@code to}, the gap of the time after a missing NBIRTH was signalled, which
     *  reaches over the whole range and the end. */
    record OpenGap(String edge, String device, long birth, long bdSeq, long atSeq, long missing, long from, Long to) {
        /** Its seq-gap when the session ends at {@code at}. */
        Emitted.SessionEvent end(long at) {
            if (to == null) return gapEvent(edge, device, birth, bdSeq, atSeq, missing, from, at);
            return gapEvent(edge, device, birth, bdSeq, atSeq, missing, Math.min(from, at), Math.max(to, at));
        }
    }

    Set<String> edges() { return edges.keySet(); }

    /** Whether no observed birth covers the edge's data since a message, or a lost connection of the bridge, showed it. */
    boolean withoutBirth(String edgeKey) {
        Edge e = edges.get(edgeKey);
        return e != null && e.birthless != null;
    }

    long countWithoutBirth() { return edges.values().stream().filter(e -> e.birthless != null).count(); }

    /** The keys of those edges, in order. */
    List<String> edgesWithoutBirth() {
        List<String> l = new ArrayList<>();
        edges.forEach((k, e) -> { if (e.birthless != null) l.add(k); });
        Collections.sort(l);
        return l;
    }

    /** Whether {@code e}, a record of the last frame, is an end that the NBIRTH of another connection wrote with no death seen. */
    boolean endedByNextBirth(Emitted e) { return nextBirthEnds.contains(e); }

    /** The open sessions of an edge: those of its current connection. An earlier connection that still waits for its death has
     *  its session-down already. */
    List<Open> open(String edgeKey) {
        Edge e = edges.get(edgeKey);
        List<Open> l = new ArrayList<>();
        if (e != null && e.current != null && !e.current.ended)
            e.current.devices.forEach((d, m) -> l.add(new Open(e.id, d, m.birth, e.current.bdSeq, m.seq, m.of(e.birth) ? e.current.end() : Math.min(m.lastObservation(), e.birth.ts))));
        return l;
    }

    List<OpenGap> openGaps(String edgeKey) {
        Edge e = edges.get(edgeKey);
        List<OpenGap> l = new ArrayList<>();
        if (e == null || e.current == null || e.current.ended) return l;
        for (PendingGap g : e.current.pending) for (String d : g.devices()) l.add(new OpenGap(e.id, d, g.birth().ts, e.current.bdSeq, g.atSeq(), g.missing(), g.from(), null));
        if (e.birthless != null) e.current.devices.forEach((d, m) -> {
            long[] w = e.birthless.written.get(d);
            long at = m.lastObservation();
            l.add(new OpenGap(e.id, d, m.birth, e.current.bdSeq, e.birthless.lastSeq(d, m), e.birthless.ahead, w != null ? Math.min(at, w[0]) : at, w != null ? Math.max(at, w[1]) : at));
        });
        return l;
    }

    /** How much the bridge holds, for the run record: none of it has a limit but the losses of one birth. */
    public Map<String, Long> held() {
        long connections = 0, births = 0, devices = 0, losses = 0;
        for (Edge e : edges.values()) {
            connections += e.connections.size();
            for (Connection c : e.connections) { births += c.births.size(); devices += c.devices.size(); }
            if (e.birth != null) losses += e.birth.losses.size();
            for (Birth b : e.earlier) losses += b.losses.size();
        }
        Map<String, Long> m = new LinkedHashMap<>();
        m.put("edges", (long) edges.size());
        m.put("connections", connections);
        m.put("births", births);
        m.put("devices", devices);
        m.put("losses", losses);
        return m;
    }

    /** Everything to write for one frame, in order. */
    public List<Emitted> accept(Frame f) {
        nextBirthEnds.clear();
        List<Emitted> out = new ArrayList<>();
        SparkplugTopic t = SparkplugTopic.parse(f.topic());
        if (t == null) { out.add(dead(f, MALFORMED, null, null)); return out; }
        switch (t.type()) {
            case "STATE", "DCMD" -> { return out; }   // host traffic: no edge session evidence
            case "NBIRTH", "NDEATH", "NCMD", "DBIRTH", "DDATA", "NDATA", "DDEATH" -> { }
            default -> { out.add(dead(f, UNSUPPORTED_TYPE, t.edge(), t.device())); return out; }
        }
        boolean device = t.device() != null;
        if (device != (t.type().startsWith("D"))) { out.add(dead(f, MALFORMED, t.edge(), t.device())); return out; }
        SparkplugPayloads.Decoded p;
        try { p = SparkplugPayloads.decode(f.payload()); }
        catch (SparkplugPayloads.Malformed e) { out.add(dead(f, MALFORMED, t.edge(), t.device())); return out; }
        if (!t.type().equals("DDEATH")) brokenOrigins += p.brokenOrigins();   // whether or not the message is used (W28); not of a death (SB11)
        // A seq outside 0 to 255 is no place in the sequence of a birth.
        if (p.seq() != null && p.seq() >= SEQ_MOD && !t.type().equals("NDEATH") && !t.type().equals("NCMD")) {
            out.add(dead(f, MALFORMED, t.edge(), t.device()));
            return out;
        }
        Edge e = edges.computeIfAbsent(t.edgeKey(), k -> new Edge(t.edge()));
        switch (t.type()) {
            case "NCMD" -> ncmd(e, f, p);
            case "NBIRTH" -> nbirth(e, t, f, p, out);
            case "NDEATH" -> ndeath(e, t, f, p, out);
            case "DBIRTH" -> dbirth(e, t, f, p, out);
            case "DDEATH" -> ddeath(e, t, f, p, out);
            default -> data(e, t, f, p, out);
        }
        return out;
    }

    /** The bridge lost its own MQTT connection: frames published until it is subscribed again are gone, births and deaths included, so
     *  no open session can be continued (its next seq could belong to a birth the bridge never saw, or be off by a multiple of 256).
     *  Every open session ends here as {@code session-down} from its last event time, and the edge's data is birthless until its next
     *  NBIRTH, exactly as after a restart of the bridge, except that the break is on record. */
    public List<Emitted> connectionLost() {
        nextBirthEnds.clear();
        List<Emitted> out = new ArrayList<>();
        for (Edge e : new java.util.TreeMap<>(edges).values()) {
            e.request = null;
            if (e.current == null || e.current.ended) continue;
            Map<String, Member> up = new LinkedHashMap<>(e.current.devices);
            List<Emitted> ends = new ArrayList<>();
            closeGaps(e, null, e.current.end(), out);   // the next birth may close the end written here at once
            down(e, ends);
            e.current.close();
            unseen(e, e.current, up, ends, e.current.end(), out);
            out.addAll(ends);
            e.current.unseen = true;
            birthlessRun(e, BIRTHLESS);
        }
        return out;
    }

    private static void ncmd(Edge e, Frame f, SparkplugPayloads.Decoded p) {
        SparkplugPayloads.DecodedMetric m = p.aliasOnly() ? null : p.metric(SparkplugPayloads.REBIRTH);
        if (m != null && Boolean.TRUE.equals(m.value()) && e.current != null && !e.current.ended) e.request = new Request(e.current, f.receivedAt());
    }

    private void nbirth(Edge e, SparkplugTopic t, Frame f, SparkplugPayloads.Decoded p, List<Emitted> out) {
        SparkplugPayloads.DecodedMetric def = p.aliasOnly() ? null : p.metric(SparkplugPayloads.GOVERNED_DEFINITION);
        SparkplugPayloads.DecodedMetric bd = p.aliasOnly() ? null : p.metric(SparkplugPayloads.BD_SEQ);
        Long bdSeq = bd == null ? null : SparkplugPayloads.integral(bd.value());
        if (p.aliasOnly()) { out.add(dead(f, ALIAS_ONLY, t.edge(), null)); return; }
        // Without its timestamp, bdSeq or definition bytes a birth cannot name a session; its data is then birthless (D4).
        if (p.timestamp() == null || bdSeq == null || def == null || !(def.value() instanceof byte[] bytes)) {
            out.add(dead(f, MALFORMED, t.edge(), null));
            return;
        }
        BirthNumber n = p.birth();
        // An NBIRTH that a later birth has overtaken, seen or not, opens nothing (SB24 b, c).
        if (e.isEarlier(n) || (n != null && e.awaited != null && e.awaited.after(n))) { out.add(dead(f, EARLIER_BIRTH, t.edge(), null)); return; }
        long ts = p.timestamp();
        Connection cur = e.current;
        boolean open = cur != null && !cur.ended, same = open && cur.bdSeq == bdSeq, timely = same && e.requested(f.receivedAt()), rebirth = timely && e.birthless == null;
        if (same && e.request != null && !timely) lateRebirths++;
        boolean later = same && e.isNotSeenYet(n);   // a birth of Muninn's own on the same connection (SB20)
        if (cur != null) e.birth.lastObservation = cur.lastObservation();
        Map<String, Member> before = open && e.birthless != null ? new LinkedHashMap<>(cur.devices) : Map.of();
        long end = before.isEmpty() ? 0 : Math.min(detected(e), ts);
        if (open) {
            closeGaps(e, null, ts, out);   // the gaps still open belong to the birth that ends here
            for (String d : List.copyOf(cur.devices.keySet())) if (!cur.devices.get(d).of(e.birth)) leave(e, cur, d, ts, out);   // not back under it
            // Another connection: this one is over, whether or not its NDEATH ever comes. Its devices end here exactly as that NDEATH would
            // have ended them had it come first. The connection itself stays open, so that the NDEATH can still be assigned to it.
            // The end is not kept in Birth.ends: a birth may close it before a DDEATH that comes late, which then writes an end of its own.
            if (!same && e.birthless == null) cur.devices.forEach((d, m) -> {
                Emitted.SessionEvent down = downEvent(e.id, d, m.birth, cur.bdSeq, m.seq, cur.end());
                nextBirthEnds.add(down);
                out.add(down);
            });
        }
        if (rebirth || later) {
            // Muninn sends such a birth when its device is back (SB12), and the DDEATH before it may have been lost: without a request that
            // explains the birth, each device is down from its last observation until it is born again. Not later than the new birth: the
            // observation is a source time, and an end after the birth would not close.
            if (!rebirth) {
                for (String d : List.copyOf(cur.devices.keySet())) leave(e, cur, d, ts, out);
            }
            cur.births.add(ts);    // a rebirth: same connection, a new session
        } else {
            boolean strict = false;
            if (same || (open && e.birthless != null)) {
                // A second NBIRTH with the same bdSeq, with neither an assigned death nor an observed rebirth between, or any NBIRTH after
                // a missing one was signalled: the earlier connection ends here as session-ambiguous, coverage unknown from its last
                // normal observation (spec Decision 10).
                boolean named = out.stream().anyMatch(x -> x instanceof Emitted.SessionEvent s && s.kind().equals(SESSION_DOWN));
                List<Emitted> events = new ArrayList<>();
                boolean repeated = bornDeaths(e, cur, t, SESSION_AMBIGUOUS, deathPayload(Math.min(detected(e), ts), ts, bdSeq, f.payload()), null, events);
                out.addAll(events);
                if (repeated || (events.isEmpty() && !named && e.birthless == null)) out.add(dead(f, repeated ? REPEAT_DEATH : NO_DEVICE, t.edge(), null));
                cur.close();
                cur.unseen = e.birthless != null;
                strict = same;
            }
            Connection c = new Connection(bdSeq);
            c.births.add(ts);
            c.strictAfter = strict;
            e.connections.add(c);
            e.current = c;
        }
        if (!before.isEmpty()) unseen(e, cur, before, List.copyOf(out), end, out);
        if (e.birth != null) {
            e.earlier.addFirst(e.birth);
            if (e.earlier.size() > EARLIER_BIRTHS) e.earlier.removeLast();
        }
        e.current.published(ts);
        e.birth = new Birth(e.current, e.births++, ts, sha256(bytes), rebirth, n);
        e.birthless = null;
        e.request = null;
        e.latestBirthTs = ts;
        // A DDEATH of this birth came before its NBIRTH: the device was up under it and is dead (SB24 c). What the DDEATH overtook may
        // still come, so the seq stays, and the device's time up to its death is a gap.
        if (n != null && n.equals(e.awaited)) for (Map.Entry<String, End> x : e.awaitedDeaths.entrySet()) {
            End d = x.getValue();
            up(e, t.edge(), x.getKey(), d.atSeq(), out);
            out.add(gapEvent(t.edge(), x.getKey(), e.birth, d.atSeq(), Math.floorMod(d.atSeq() - 1, SEQ_MOD), e.current.lastObservation(), d.from()));
            die(e, t.edge(), x.getKey(), d.atSeq(), d.from(), out);
        }
        e.awaited = null;
        e.awaitedDeaths.clear();
    }

    private void dbirth(Edge e, SparkplugTopic t, Frame f, SparkplugPayloads.Decoded p, List<Emitted> out) {
        if (p.seq() == null) { out.add(dead(f, MALFORMED, t.edge(), t.device())); return; }
        long seq = p.seq();
        String device = t.device();
        if (e.isEarlier(p.birth()) || over(e, p) != null) { out.add(dead(f, EARLIER_BIRTH, t.edge(), device)); return; }
        // A DBIRTH never names a device for the birthless events (D4 counts dead-lettered DDATA only).
        if (e.isNotSeenYet(p.birth())) { notSeenYet(e, p.birth()); out.add(dead(f, birthlessRun(e, MISSING_BIRTH).reason, t.edge(), device)); return; }
        if (!e.covered()) { out.add(dead(f, birthlessRun(e, BIRTHLESS).reason, t.edge(), device)); return; }
        Connection c = e.current;
        Birth b = e.birth;
        if (b.born.contains(device)) {
            if (b.dead.containsKey(device) ? b.names(p.birth()) || b.beforeDeath(device, seq) : b.names(p.birth())) {
                c.published(p.timestamp());
                // Sent before the DDEATH, which it does not undo (SB19), or overtaken by the device's own data, which has brought it up.
                if (JoiningRecord.marks(p)) b.joining.add(device);
                if (b.dead.containsKey(device)) out.add(dead(f, DEVICE_DEAD, t.edge(), device));
                else if (p.aliasOnly()) out.add(dead(f, ALIAS_ONLY, t.edge(), device));
                refused(e, t, seq, out);
                return;
            }
            // A DBIRTH repeated without an NBIRTH: the birth of a connection was lost (QoS 0). No event and no connection ends here;
            // from this frame on, the edge's data belongs to the unobserved birth until the next NBIRTH.
            out.add(dead(f, birthlessRun(e, MISSING_BIRTH).reason, t.edge(), device));
            return;
        }
        c.published(p.timestamp());
        if (JoiningRecord.marks(p)) b.joining.add(device);
        Long et = p.aliasOnly() || joins(b, t, p) ? null : eventTime(p);   // a joining DBIRTH has no event time, only its birth time
        up(e, t.edge(), device, seq, out);
        gap(e, c, t, seq, et, out);
        // A DBIRTH is never written as a process message; its member timestamps are observations of the session. An alias-only one
        // still names its device and consumes its seq, and its frame is kept on the dead-letter as the refused input.
        if (p.aliasOnly()) out.add(dead(f, ALIAS_ONLY, t.edge(), device));
        else observe(e, c, device, et);
    }

    /** A DDEATH: the device ends now, at the payload's time, whatever is still missing before it (SB19). */
    private void ddeath(Edge e, SparkplugTopic t, Frame f, SparkplugPayloads.Decoded p, List<Emitted> out) {
        if (p.seq() == null || p.timestamp() == null) { out.add(dead(f, MALFORMED, t.edge(), t.device())); return; }
        long seq = p.seq(), at = p.timestamp();
        String device = t.device();
        Birth over = over(e, p);
        if (over != null) { lateDeath(e, over, t, f, seq, at, out); return; }
        if (e.isEarlier(p.birth())) { out.add(dead(f, EARLIER_BIRTH, t.edge(), device)); return; }
        if (e.isNotSeenYet(p.birth())) {
            notSeenYet(e, p.birth());
            if (p.birth().equals(e.awaited)) e.awaitedDeaths.putIfAbsent(device, new End(at, seq));
            e.waiting.add(device);
            out.add(dead(f, birthlessRun(e, MISSING_BIRTH).reason, t.edge(), device));
            return;
        }
        if (!e.covered()) { out.add(dead(f, birthlessRun(e, BIRTHLESS).reason, t.edge(), device)); return; }
        Birth b = e.birth;
        e.current.published(at);
        if (b.dead.containsKey(device) || (e.waiting.contains(device) && !b.names(p.birth()))) {
            refused(e, t, seq, out);
            out.add(dead(f, REPEAT_DEATH, t.edge(), device));
            return;
        }
        if (!b.born.contains(device)) unannounced(e, device, seq, out);   // its DBIRTH was lost: the death names it
        long ahead = Math.floorMod(seq - b.expectedSeq, SEQ_MOD);
        if (ahead < SEQ_MOD / 2) gap(e, e.current, t, seq, null, out);
        // Overtaken, or more than half the range was lost: the seq cannot tell. The device's time up to its death is a gap either way;
        // the other devices' losses show in the next message that counts.
        else out.add(gapEvent(t.edge(), device, b, seq, ahead, e.current.lastObservation(), at));
        // session-down covers nothing before the death, so the device's open gaps close there; they stay open for the other devices.
        closeGaps(e, device, at, out);
        die(e, t.edge(), device, seq, at, out);
    }

    /** {@link Edge#over} of a message. One of the open connection, also one that is refused, counts for the limit of its end and shows
     *  how far its seq has come. */
    private static Birth over(Edge e, SparkplugPayloads.Decoded p) {
        Birth b = e.over(p.birth());
        if (b != null && b == e.birth && !b.connection.ended) {
            b.connection.published(p.timestamp());
            if (e.birthless != null && p.seq() != null) e.birthless.saw(p.seq(), b.expectedSeq);
        }
        return b;
    }

    /** A DDEATH of a birth that is over: an end of that birth only. It changes nothing of the current session. */
    private static void lateDeath(Edge e, Birth b, SparkplugTopic t, Frame f, long seq, long at, List<Emitted> out) {
        String device = t.device();
        if (!b.born.contains(device)) {
            out.add(dead(f, EARLIER_BIRTH, t.edge(), device));
            if (b != e.birth) hole(e, b, seq, at, out);
            return;
        }
        End end = b.ends.get(device);
        if (b.dead.containsKey(device) || (end != null && end.from() <= at)) {   // the end that is written covers this one
            b.dead.putIfAbsent(device, seq);
            out.add(dead(f, REPEAT_DEATH, t.edge(), device));
        } else {
            b.dead.put(device, seq);
            // The latest birth is here when a larger number was seen: its open gaps are still in the connection, and an NDEATH drops them.
            if (b == e.birth && !b.connection.ended) closeGaps(e, device, at, out);
            long missing = Math.floorMod(seq - b.expectedSeq, SEQ_MOD);
            Member up = b.connection.devices.get(device);
            // Also a device of an earlier birth that is not back yet: it was up when the missing NBIRTH was signalled. What is missing of that
            // birth is then in the same gap, from the birth's last observation.
            if (b.connection == e.current && !b.connection.ended && e.birthless != null && up != null && up.of(b)) {
                boolean shown = b != e.birth && missing != 0 && missing < SEQ_MOD / 2;
                unseen(e, b.connection, device, up, seq, b == e.birth ? e.birthless.ahead : shown ? missing : 0, at, shown ? b.lastObservation : at, out);
            } else if (missing != 0) out.add(gapEvent(t.edge(), device, b, seq, missing, b == e.birth ? b.connection.lastObservation() : b.lastObservation, at));
            // Two ends in Birth.ends with one atSeq would be one identity with two contents, an IDENTITY_CONFLICT; the time between is a gap then.
            if (end != null && end.atSeq() == seq) out.add(gapEvent(t.edge(), device, b, seq, 1, at, end.from()));
            else end(b, device, seq, at, t.edge(), out);
        }
        if (b != e.birth) hole(e, b, seq, at, out);   // of the other devices: this one is dead
        // Not up since: the connection has nothing left to end for the device.
        Member m = b.connection.devices.get(device);
        if (m != null && m.of(b)) b.connection.devices.remove(device);
    }

    /** A message of an earlier birth shows messages of that birth that are missing before it, for the devices that were up under it and that
     *  no DDEATH ended. The current session's own seq and observations stay as they are. */
    private static void hole(Edge e, Birth b, long seq, long to, List<Emitted> out) {
        long missing = Math.floorMod(seq - b.expectedSeq, SEQ_MOD);
        if (missing >= SEQ_MOD / 2) return;   // overtaken by one that has shown it
        if (missing != 0) for (String d : b.born) if (!b.dead.containsKey(d)) out.add(gapEvent(e.id, d, b, seq, missing, b.lastObservation, to));
        b.expectedSeq = (seq + 1) % SEQ_MOD;
        b.lastObservation = to;
    }

    /** A missing NBIRTH was signalled and the connection {@code c} that was open ends: what was lost of it since the signal is not known,
     *  and its messages that still named it changed neither its seq nor its observations. One seq-gap for each of its devices {@code up},
     *  with the time of the device's own event among {@code ends}. {@code end}, the time the connection ends at, takes its place when that
     *  event is missing (a repeated death), and goes with it when a session-ambiguous had to start later. */
    private static void unseen(Edge e, Connection c, Map<String, Member> up, List<Emitted> ends, long end, List<Emitted> out) {
        if (e.birthless == null) return;
        for (Map.Entry<String, Member> x : up.entrySet()) {
            long at = end, also = end;
            for (Emitted y : ends) if (y instanceof Emitted.SessionEvent s && s.device().equals(x.getKey())) {
                if (s.kind().equals(SESSION_DOWN)) at = also = (Long) s.payload().get("from");
                else if (s.kind().equals(SESSION_AMBIGUOUS)) at = (Long) s.payload().get("detectedEventTime");
            }
            unseen(e, c, x.getKey(), x.getValue(), e.birthless.lastSeq(x.getKey(), x.getValue()), e.birthless.ahead, at, also, out);
        }
    }

    /** The seq-gap of one device: from the earliest to the latest of its own last observation before the signal, the source times of what was
     *  still written of it, and {@code at} and {@code also}. It is written also where the end written with it starts before it: the next
     *  birth may close that end before the last of these times. {@code missing} is how far the seq of the birth was seen past the expected
     *  one, 0 when it was not: the number of lost messages is not known then. */
    private static void unseen(Edge e, Connection c, String device, Member m, long seq, long missing, long at, long also, List<Emitted> out) {
        long[] w = e.birthless.written.getOrDefault(device, new long[]{at, at});
        long own = m.lastObservation(), from = Math.min(Math.min(own, w[0]), Math.min(at, also)), to = Math.max(Math.max(own, w[1]), Math.max(at, also));
        out.add(gapEvent(e.id, device, m.birth, c.bdSeq, seq, missing, from, to));
    }

    /** Remembers the largest number of a birth whose NBIRTH has not arrived. The deaths of a smaller one keep their devices waiting only. */
    private static void notSeenYet(Edge e, BirthNumber n) {
        if (e.awaited != null && !n.after(e.awaited)) return;
        e.awaited = n;
        e.awaitedDeaths.clear();
    }

    private static void die(Edge e, String edge, String device, long seq, long at, List<Emitted> out) {
        e.birth.dead.put(device, seq);
        e.waiting.add(device);
        e.current.devices.remove(device);
        end(e.birth, device, seq, at, edge, out);
    }

    /** The seq of a refused message: it counts when it is the next one or up to half the range ahead, and never moves back. */
    private static void refused(Edge e, SparkplugTopic t, long seq, List<Emitted> out) {
        if (Math.floorMod(seq - e.birth.expectedSeq, SEQ_MOD) < SEQ_MOD / 2) gap(e, e.current, t, seq, null, out);
    }

    private void data(Edge e, SparkplugTopic t, Frame f, SparkplugPayloads.Decoded p, List<Emitted> out) {
        if (p.seq() == null || p.timestamp() == null) { out.add(dead(f, MALFORMED, t.edge(), t.device())); return; }
        long seq = p.seq();
        String device = t.device();
        Birth over = over(e, p);
        if (over == null && e.isEarlier(p.birth())) { out.add(dead(f, EARLIER_BIRTH, t.edge(), device)); return; }
        if (e.isNotSeenYet(p.birth())) { notSeenYet(e, p.birth()); birthlessData(e, t, f, seq, MISSING_BIRTH, out); return; }
        if (over == null && !e.covered()) { birthlessData(e, t, f, seq, BIRTHLESS, out); return; }
        Connection c = e.current;
        Birth b = over != null ? over : e.birth;
        SampleNumber sample = null;
        JoiningRecord record = null;
        boolean joins = joins(b, t, p), broken = false, late = b.beforeDeath(device, seq);
        if (!p.aliasOnly()) try {
            sample = SampleNumber.of(p, b.definitionSha256);
            if (joins) record = JoiningRecord.of(t.group(), p, sample);
        } catch (SampleNumber.Broken x) { broken = true; }
        // A replayed sample is older than the session's live ones and a broken message has no usable time: neither is the last
        // observation, nor a bound of a seq-gap, which then waits for the next live message. Both still consume their seq.
        // Of a joining device only a result has an event time; its other records carry Muninn's clock.
        boolean untimed = joins && (record == null || !record.recordKind().equals(JoiningRecord.RESULT));
        Long et = p.aliasOnly() || broken || untimed || (sample != null && sample.historical()) ? null : eventTime(p);
        if (over != null) {   // a record of its own birth, for a device known under it; nothing of the current session changes
            boolean inRun = b == e.birth && e.birthless != null;
            if (b != e.birth && !late && et != null) hole(e, b, seq, et, out);   // one without a time leaves it to the next
            if (!b.born.contains(device)) {
                if (inRun && device != null) e.birthless.deviceSeq.put(device, seq);   // refused like the rest of the run's data: its next death names it
                out.add(dead(f, EARLIER_BIRTH, t.edge(), device));
                return;
            }
            if (b.dead.containsKey(device) && !late) { out.add(dead(f, DEVICE_DEAD, t.edge(), device)); return; }
        } else if (!late) {   // late: a record from before the device's death, whose gap is written; the seq is already past it
            // seq returning to 0 without an NBIRTH (an expected wrap 255 -> 0 is not one): the signal, handled like any later birthless data.
            // Not for a numbered sample: Muninn's births take 0 and 1, so its data has 0 only after a wrap, and what was lost before it is a
            // gap. Nor for data that names this birth.
            if (seq == 0 && b.expectedSeq != 0 && sample == null && !b.names(p.birth())) { birthlessData(e, t, f, seq, MISSING_BIRTH, out); return; }
            c.published(p.timestamp());
            // Data that names the latest birth proves that a waiting device is born again and its DBIRTH lost.
            if (b.dead.containsKey(device) || (e.waiting.contains(device) && !b.names(p.birth()))) {
                refused(e, t, seq, out);
                out.add(dead(f, DEVICE_DEAD, t.edge(), device));
                return;
            }
            otherStream(b, p);
            if (device != null && !b.born.contains(device)) unannounced(e, device, seq, out);   // its DBIRTH was lost: the data names it
            gap(e, c, t, seq, et, out);
            if (device != null) c.devices.get(device).seq = seq;
            observe(e, c, device, et);
        } else otherStream(b, p);
        if (p.aliasOnly()) { out.add(dead(f, ALIAS_ONLY, t.edge(), t.device())); return; }
        if (t.device() == null) { out.add(dead(f, NO_DEVICE, t.edge(), null)); return; }   // NDATA: no device to key it
        if (broken) { out.add(dead(f, joins ? MALFORMED_JOINING : MALFORMED_SAMPLE, t.edge(), t.device())); return; }
        if (joins && !joining.contains(t.device())) { out.add(dead(f, UNREGISTERED_JOINING, t.edge(), t.device())); return; }
        List<Emitted.Member> members = new ArrayList<>();
        for (SparkplugPayloads.DecodedMetric m : p.metrics())
            members.add(new Emitted.Member(m.name(), value(m), SparkplugPayloads.property(m.properties(), SparkplugPayloads.UA_STATUSCODE),
                SparkplugPayloads.property(m.properties(), SparkplugPayloads.QUALITY), m.timestamp(),
                SparkplugPayloads.property(m.properties(), SparkplugPayloads.UA_SERVER_TIMESTAMP), missingReason(m),
                joins && m.type() != null ? m.type().toString() : null));
        if (over != null && e.birthless != null && b.connection == e.current) {
            Member up = b.connection.devices.get(t.device());   // not back yet since an earlier birth: its records count too
            if (b == e.birth || (up != null && up.of(b))) e.birthless.wrote(t.device(), up, seq, members);
        }
        out.add(new Emitted.ProcessMessage(t.edge(), t.device(), b.ts, b.connection.bdSeq, seq, p.timestamp(), f.receivedAt(),
            b.definitionSha256, List.copyOf(members), sample, record));
    }

    private void otherStream(Birth b, SparkplugPayloads.Decoded p) {
        if (p.birth() != null && b.number != null && !p.birth().stream().equals(b.number.stream())) otherStreams++;
    }

    /** Whether a device's messages are records of Q-wire event v2: it is registered, its DBIRTH said so, or the message itself does. */
    private boolean joins(Birth b, SparkplugTopic t, SparkplugPayloads.Decoded p) {
        return (t.device() != null && (joining.contains(t.device()) || b.joining.contains(t.device()))) || JoiningRecord.marks(p);
    }

    private void ndeath(Edge e, SparkplugTopic t, Frame f, SparkplugPayloads.Decoded p, List<Emitted> out) {
        SparkplugPayloads.DecodedMetric bd = p.aliasOnly() ? null : p.metric(SparkplugPayloads.BD_SEQ);
        Long b = bd == null ? null : SparkplugPayloads.integral(bd.value());
        if (p.aliasOnly()) { out.add(dead(f, ALIAS_ONLY, t.edge(), null)); return; }
        if (b == null || p.timestamp() == null) { out.add(dead(f, MALFORMED, t.edge(), null)); return; }
        long d = p.timestamp();
        if (e.birthless != null || e.current == null || e.birthsBackwards()) { unknownBoundaryDeath(e, t, f, d, b, out); return; }
        Connection target = null;
        boolean byStopPath = false;
        for (Connection c : e.connections)   // (i) the latest unended connection whose latest birth is at or before the death
            if (!c.ended && c.bdSeq == b && c.latestBirth() <= d && (target == null || c.latestBirth() > target.latestBirth())) target = c;
        if (target != null) byStopPath = true;
        else {
            Long first = null;
            for (Connection c : e.connections)   // (ii) the connection of the first birth after it
                if (!c.ended && c.bdSeq == b) for (long birth : c.births) if (birth > d && (first == null || birth < first)) { first = birth; target = c; }
        }
        for (Connection c : e.connections) if (c != target) for (long birth : c.births) if (birth == d) { unknownBoundaryDeath(e, t, f, d, b, out); return; }
        if (target == null && e.current.bdSeq != b)
            for (Connection c : e.connections)
                if (c.unseen && c.bdSeq == b) {   // the session-down written when the bridge lost the broker already covers it
                    c.unseen = false;
                    out.add(dead(f, REPEAT_DEATH, t.edge(), null));
                    return;
                }
        if (target == null || (target.strictAfter && !(byStopPath && d > target.latestBirth()))) {
            // (iii), or a death a strict connection does not take: session-ambiguous on the latest connection, which stays open.
            List<Emitted> events = new ArrayList<>();
            boolean repeated = bornDeaths(e, e.current, t, SESSION_AMBIGUOUS, deathPayload(detected(e), d, b, f.payload()), null, events);
            out.addAll(events);
            if (events.isEmpty() || repeated) out.add(dead(f, repeated ? REPEAT_DEATH : NO_DEVICE, t.edge(), null));
            return;
        }
        if (target == e.current) {
            e.birth.died = true;
            e.request = null;
            if (!target.devices.isEmpty()) down(e, out);
        }
        target.close();
        if (target.devices.isEmpty() && out.isEmpty()) { out.add(dead(f, NO_DEVICE, t.edge(), null)); return; }
        if (target != e.current) {
            List<Emitted> events = new ArrayList<>();
            boolean repeated = bornDeaths(e, target, t, STALE_DEATH, deathPayload(detected(e), d, b, f.payload()), null, events);
            out.addAll(events);
            if (repeated) out.add(dead(f, REPEAT_DEATH, t.edge(), null));
        }
    }

    /** {@code session-down} of the current connection for every device it has: from {@link Connection#end} for a device of the
     *  latest birth, from its own one for a device that did not come back under it. */
    private static void down(Edge e, List<Emitted> out) {
        Connection c = e.current;
        // A gap that waits for its time starts at the last observation and lies in the end written here, unless that end starts earlier:
        // the next birth may then close it before the gap's own start. Only a next birth in the millisecond of the gap leaves nothing of it.
        if (c.end() < c.lastObservation()) closeGaps(e, null, c.end(), out);
        for (String d : List.copyOf(c.devices.keySet())) {
            Member m = c.devices.get(d);
            if (m.of(e.birth)) end(e.birth, d, m.seq, c.end(), e.id, out);
            else leave(e, c, d, e.birth.ts, out);
        }
    }

    /** Ends a device of the connection in the birth it last came up under, from its own last observation. That is a source time, so it is
     *  not later than an NBIRTH that came since, neither the latest one nor the one received at {@code ts}: an end after them might never
     *  close. */
    private static void leave(Edge e, Connection c, String device, long ts, List<Emitted> out) {
        Member m = c.devices.remove(device);
        long from = Math.min(ts, m.lastObservation());
        if (!m.of(e.birth)) from = Math.min(from, e.birth.ts);
        Birth b = e.held(m);
        if (b != null) b.ends.put(device, new End(from, m.seq));
        out.add(downEvent(e.id, device, m.birth, c.bdSeq, m.seq, from));
    }

    private static void end(Birth b, String device, long atSeq, long from, String edge, List<Emitted> out) {
        b.ends.put(device, new End(from, atSeq));
        out.add(downEvent(edge, device, b.ts, b.connection.bdSeq, atSeq, from));
    }

    static Emitted.SessionEvent downEvent(String edge, String device, long birth, long bdSeq, long atSeq, long from) {
        Map<String, Object> pl = new LinkedHashMap<>();
        pl.put("from", from);
        pl.put("to", null);
        return new Emitted.SessionEvent(edge, device, birth, bdSeq, SESSION_DOWN, atSeq, pl);
    }

    /** A death while the connection boundary cannot be established: session-ambiguous for every device. Devices named by the edge's
     *  dead-lettered birthless DDATA get the birthless shape (plan D4); the other devices of the unended born connection get the born
     *  shape with this death's payload, and that connection ends. Its gaps still waiting for a time end at detectedEventTime, the start of
     *  the unknown interval, also when that is not after their start: no later message could write them (S14). A death that names no
     *  device is dead-lettered. */
    private void unknownBoundaryDeath(Edge e, SparkplugTopic t, Frame f, long d, long b, List<Emitted> out) {
        Map<String, Long> named = e.birthless == null ? Map.of() : e.birthless.deviceSeq;
        Long detected = detected(e);
        Map<String, Object> payload = deathPayload(detected, d, b, f.payload());
        List<Emitted> events = new ArrayList<>();
        for (Map.Entry<String, Long> x : named.entrySet()) {
            // This shape names no birth, so the device's own last session-up would close its interval at once when its time is not after that
            // birth, as with a source clock that is behind: the interval starts after that birth then, and the time before it is a gap.
            Birth up = e.lastUp.get(x.getKey());
            boolean closed = up != null && detected <= up.ts;
            Member m = e.current == null ? null : e.current.devices.get(x.getKey());   // null when the device has ended since, or came up in an earlier connection
            if (closed && (m == null || e.current.ended)) {   // the gap of a device of the open connection is written below
                End end = up.ends.get(x.getKey());
                events.add(gapEvent(e.id, x.getKey(), up, m != null ? m.seq : end != null ? end.atSeq() : x.getValue(), 0,
                    m != null ? Math.min(m.lastObservation(), detected) : detected, up.ts + 1));
            }
            events.add(new Emitted.SessionEvent(t.edge(), x.getKey(), null, b, SESSION_AMBIGUOUS, x.getValue(),
                closed ? deathPayload(up.ts + 1, d, b, f.payload()) : payload));
        }
        boolean repeated = false;
        Connection c = e.current;
        if (c != null && !c.ended) {
            closeGaps(e, null, detected, out);
            repeated = bornDeaths(e, c, t, SESSION_AMBIGUOUS, payload, named.keySet(), events);
            unseen(e, c, c.devices, events, detected, out);
            c.close();
        }
        out.addAll(events);
        if (events.isEmpty() || repeated) out.add(dead(f, repeated ? REPEAT_DEATH : NO_DEVICE, t.edge(), null));
        e.birthless = null;
        e.request = null;
    }

    /** Born-shape stale-death or session-ambiguous for every device of {@code c} not in {@code skip}, at most one per identity (edge,
     *  device, birthPublishTs, bdSeq, kind, atSeq): a later death with a different payload digest for the same identity emits nothing
     *  (its unknown interval lies inside the first one's) and the method returns true so the frame is dead-lettered repeat-death. */
    private boolean bornDeaths(Edge e, Connection c, SparkplugTopic t, String kind, Map<String, Object> payload, Set<String> skip, List<Emitted> out) {
        if (c == null) return false;
        boolean repeated = false;
        String digest = (String) payload.get("payloadDigest");
        for (Map.Entry<String, Member> x : c.devices.entrySet()) {
            if (skip != null && skip.contains(x.getKey())) continue;
            Member m = x.getValue();
            String id = t.edgeKey() + "\u0000" + x.getKey() + "\u0000" + m.birth + "\u0000" + c.bdSeq + "\u0000" + kind + "\u0000" + m.seq;
            String seen = deaths.putIfAbsent(id, digest);
            if (seen != null && !seen.equals(digest)) { repeated = true; continue; }
            out.add(new Emitted.SessionEvent(t.edge(), x.getKey(), m.birth, c.bdSeq, kind, m.seq, payload));
        }
        return repeated;
    }

    /** Opens (or continues) the edge's birthless run; the reason of the run that is already open is kept. */
    private static Birthless birthlessRun(Edge e, String reason) {
        if (e.birthless == null) e.birthless = new Birthless(reason);
        return e.birthless;
    }

    /** Birthless DDATA (or NDATA): dead-lettered once, and a DDATA's device is named for the edge's next death. */
    private static void birthlessData(Edge e, SparkplugTopic t, Frame f, long seq, String reason, List<Emitted> out) {
        Birthless run = birthlessRun(e, reason);
        if (t.device() != null) run.deviceSeq.put(t.device(), seq);
        out.add(dead(f, run.reason, t.edge(), t.device()));
    }

    private void up(Edge e, String edge, String device, long seq, List<Emitted> out) {
        Birth b = e.birth;
        long bdSeq = b.connection.bdSeq;
        b.born.add(device);
        e.lastUp.put(device, b);
        b.connection.devices.put(device, new Member(b, seq));
        e.waiting.remove(device);
        Map<String, Object> pl = new LinkedHashMap<>();
        pl.put("at", b.ts);
        pl.put("rebirth", b.rebirth);
        out.add(new Emitted.SessionEvent(edge, device, b.ts, bdSeq, SESSION_UP, seq, pl));
        String pin = pins.get(device);
        if (pin == null) unpinned.add(device);
        else if (!pin.equals(b.definitionSha256))
            out.add(new Emitted.SessionEvent(edge, device, b.ts, bdSeq, DEFINITION_CHANGED, seq, null));
    }

    /** A device whose DBIRTH under the latest birth was lost. Data of its own may have been lost with it, and another device's message may
     *  have shown that loss already, so the device takes part in every loss of the birth so far, as if its DBIRTH had arrived. */
    private void unannounced(Edge e, String device, long seq, List<Emitted> out) {
        up(e, e.id, device, seq, out);
        for (Loss l : e.birth.losses) {
            if (l.to() != null) out.add(gapEvent(e.id, device, e.birth, l.atSeq(), l.missing(), l.from(), l.to()));
            else e.current.pending.add(new PendingGap(e.birth, l.atSeq(), l.missing(), l.from(), List.of(device)));
        }
    }

    /** seq-gap with the event times of the messages before and after and the missing count; seq wraps at 256. A gap whose following
     *  message has no valid event time waits in the connection until a message that has one; that time is its {@code to}. No seq-gap
     *  is written with a null {@code to}, and no time is made up. */
    private static void gap(Edge e, Connection c, SparkplugTopic t, long seq, Long after, List<Emitted> out) {
        Birth b = e.birth;
        if (seq != b.expectedSeq) {   // a loss of the devices that are up under this birth
            List<String> up = c.devices.entrySet().stream().filter(x -> x.getValue().of(b)).map(Map.Entry::getKey).toList();
            long missing = Math.floorMod(seq - b.expectedSeq, SEQ_MOD);
            if (!up.isEmpty()) c.pending.add(new PendingGap(b, seq, missing, c.lastObservation(), up));
            b.losses.add(new Loss(seq, missing, c.lastObservation(), null));
        }
        b.expectedSeq = (seq + 1) % SEQ_MOD;
        if (after != null) closeGaps(e, null, after, out);
    }

    /** Writes the open gaps of the current connection with the end {@code to}: of one device, or of all when {@code device} is null. */
    private static void closeGaps(Edge e, String device, long to, List<Emitted> out) {
        List<PendingGap> open = new ArrayList<>();
        for (PendingGap g : e.current.pending) {
            for (String d : g.devices()) if (device == null || d.equals(device)) out.add(gapEvent(e.id, d, g.birth(), g.atSeq(), g.missing(), g.from(), to));
            List<String> rest = device == null ? List.of() : g.devices().stream().filter(d -> !d.equals(device)).toList();
            if (!rest.isEmpty()) open.add(new PendingGap(g.birth(), g.atSeq(), g.missing(), g.from(), rest));
        }
        e.current.pending.clear();
        e.current.pending.addAll(open);
        if (device != null) return;   // the end of one device is no end for one not seen yet
        List<Loss> losses = e.birth.losses;
        losses.replaceAll(l -> l.to() != null ? l : new Loss(l.atSeq(), l.missing(), l.from(), to));
        while (losses.size() > LOSSES) losses.set(0, Loss.join(losses.get(0), losses.remove(1)));
    }

    private static Emitted.SessionEvent gapEvent(String edge, String device, Birth b, long atSeq, long missing, long from, long to) {
        return gapEvent(edge, device, b.ts, b.connection.bdSeq, atSeq, missing, from, to);
    }

    private static Emitted.SessionEvent gapEvent(String edge, String device, long birth, long bdSeq, long atSeq, long missing, long from, long to) {
        Map<String, Object> pl = new LinkedHashMap<>();
        pl.put("from", from);
        pl.put("to", to);
        pl.put("missing", missing);
        return new Emitted.SessionEvent(edge, device, birth, bdSeq, SEQ_GAP, atSeq, pl);
    }

    private static void observe(Edge e, Connection c, String device, Long eventTime) {
        if (eventTime == null) return;
        c.lastEventTime = eventTime;
        if (device != null) c.devices.get(device).time = eventTime;
        if (e.maxEventTime == null || eventTime > e.maxEventTime) e.maxEventTime = eventTime;
    }

    /** detectedEventTime: the largest valid telemetry event time held for the edge; if none, the latest birth time; if neither, null. Not
     *  after the last message of the latest connection, like {@link Connection#end}. Taken once, when the death (or the birth that ends the
     *  connection) is observed. */
    private static Long detected(Edge e) {
        if (e.current == null) return null;
        return Math.min(e.maxEventTime != null ? e.maxEventTime : e.latestBirthTs, e.current.lastPublish);
    }

    private static Map<String, Object> deathPayload(Long detected, long rawPublishTs, long bdSeq, byte[] raw) {
        Map<String, Object> pl = new LinkedHashMap<>();
        pl.put("detectedEventTime", detected);
        pl.put("rawPublishTs", rawPublishTs);
        pl.put("bdSeq", bdSeq);
        pl.put("payloadDigest", sha256(raw));
        return pl;
    }

    /** A message's event time: the largest member source timestamp; null when none carries one. */
    private static Long eventTime(SparkplugPayloads.Decoded p) {
        Long t = null;
        for (SparkplugPayloads.DecodedMetric m : p.metrics()) if (m.timestamp() != null && m.timestamp() >= 0 && m.timestamp() <= Records.MAX_SAFE && (t == null || m.timestamp() > t)) t = m.timestamp();
        return t;
    }

    /** Q-wire v1 (docs/contracts/upstream/q-wire.md): a metric flagged null on the wire carries its {@code missing_reason} into the
     *  member as the raw string, a value outside the contract's table included (fail closed: the member is missing either way, its value
     *  is null). A non-null metric never carries one, even if the wire sends the property (W2 puts it only on null metrics), so the
     *  record of every member with a value stays as it was before Q-wire v1. Null when the metric has a value or no reason. */
    private static String missingReason(SparkplugPayloads.DecodedMetric m) {
        return m.isNull() ? SparkplugPayloads.text(m.properties(), SparkplugPayloads.MISSING_REASON) : null;
    }

    /** A metric value as a record value, member by member, so one value the contract cannot carry never costs the message its healthy
     *  members: the types Muninn maps from OPC UA (Boolean, Int32, UInt32, Int64, Float, Double, String, DateTime) and the other scalar
     *  Sparkplug types; a Float widens exactly to binary64; a DateTime is epoch ms. A signed infinity stays a Double infinity (written as
     *  the literal 1e400 or -1e400, which both readers read as that infinity: spec reason {@code non-finite}). NaN, which neither reader
     *  accepts as a token, and the types with no JSON value in the contract (Bytes, DataSet, Template, File, arrays) become null, which
     *  the readers reject as that member's value; the member keeps its name and metadata. */
    private static Object value(SparkplugPayloads.DecodedMetric m) {
        if (m.isNull()) return null;
        Object v = m.value();
        MetricDataType type = m.type();
        if (v == null || type == null) return null;
        // Matched by name (Tahu's MetricDataType is a class whose toString is the type name, the vocabulary Muninn writes).
        switch (type.toString()) {
            case "Boolean": return v instanceof Boolean ? v : null;
            case "String": case "Text": case "UUID": return v instanceof String ? v : null;
            case "Float": case "Double": {
                if (!(v instanceof Float) && !(v instanceof Double)) return null;
                double d = ((Number) v).doubleValue();
                return Double.isNaN(d) ? null : (Object) d;
            }
            case "Int8": case "Int16": case "Int32": case "Int64": case "UInt8": case "UInt16": case "UInt32": case "UInt64": {
                BigInteger i;
                if (v instanceof BigInteger b) i = b;
                else if (v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte) i = BigInteger.valueOf(((Number) v).longValue());
                else return null;
                // Both readers take a numeric value as binary64 and digest it in JCS, whose integers stop at 2^53 - 1: an integer beyond
                // that is written as the binary64 the readers would hold, so the record keeps its canonical digest.
                return i.abs().compareTo(BigInteger.valueOf(Records.MAX_SAFE)) <= 0 ? (Object) i.longValue() : (Object) i.doubleValue();
            }
            case "DateTime": return v instanceof Date dt ? (Object) dt.getTime() : null;
            default: return null;
        }
    }

    private static Emitted.DeadLetter dead(Frame f, String reason, String edge, String device) {
        return new Emitted.DeadLetter(f.topic(), f.payload().clone(), f.receivedAt(), reason, edge, device);
    }

    static String sha256(byte[] b) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b)); }
        catch (NoSuchAlgorithmException x) { throw new IllegalStateException(x); }
    }
}
