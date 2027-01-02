package yggdrasil.forseti.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.Consumer;

/** What the bridge must still write when it starts again after a stop or a crash ({@code --session-store}): the open sessions, the gaps
 *  that wait for their end, and the session events Kafka has not acknowledged. Everything here happens before the records of a frame
 *  are sent, on the one thread that sends them; only the acknowledgements come from the producer's thread.
 *
 *  <p>A session's {@code from} is where its end would start if the bridge died now: no record of it that Kafka may not have is earlier.
 *  It moves up only when everything sent by then is acknowledged, and down before an earlier record is sent. A session that is over, or
 *  an old one of which a late record is sent, stays until all its records are acknowledged.
 *
 *  <p>The end does not cover every member of a message. It closes at the next birth, which is only known not to be before the messages the
 *  bridge has, so a member at or after its own message's time can lie behind it. And a member can be older than the message's latest one;
 *  {@code from} does not follow it, because a value that has not changed for hours would put the whole session outside. The times of such
 *  members are kept as {@link Spot}s, and each is a gap at the next start. So are all members of a session born
 *  in the same millisecond as another of its device, whose birth can close the end at once, and the late
 *  ones of a session that is over, of which the store may not know that any more.
 *
 *  <p>An end that the NBIRTH of another connection wrote ({@link BridgeCore#endedByNextBirth}) is only added to the events that are sent
 *  again. It changes nothing else here: not what the file says of the sessions, nor when a checkpoint is complete or a session leaves.
 *  Where this class says that everything must be acknowledged, it does not count. */
final class SessionStore {
    /** How often {@code from} is moved up. A crash makes the written end start up to this much, and the time of the acknowledgements, too early. */
    static final long CHECKPOINT_MS = 1_000;
    /** How far a spot reaches past the member it is for, so that members that go on in time do not cost a write each. */
    static final long SPOT_MS = 1_000;
    /** The same when another session's spot has the store written: a device that is quiet for hours has no gap of hours. */
    static final long SPOT_MAX_MS = 5_000;
    private static final long NONE = Long.MAX_VALUE;
    private static final ObjectMapper JSON = new ObjectMapper();

    private record Key(String edge, String device, long birth, long bdSeq) {}

    private static final class Session {
        final String edgeKey;
        long atSeq, from;
        long last;                       // the number that the last message sent of it has at most
        boolean over;                    // not open in the core: it leaves when its last message is acknowledged
        long later = Long.MAX_VALUE;     // the earliest time sent of it since the last checkpoint began
        final List<Spot> spots = new ArrayList<>();
        boolean twin;                    // another session of the device was born in the same millisecond before it
        final Set<Spot> latest = new HashSet<>();   // the spots of its last message
        Session(String edgeKey, long atSeq, long from) { this.edgeKey = edgeKey; this.atSeq = atSeq; this.from = from; }
    }

    /** A time in which the end of a session may not cover its members sent. */
    private static final class Spot {
        long from, to;
        long last;                       // the latest member in it
        long since = NONE;               // the earliest member in it since the last checkpoint began
        boolean before;                  // one was sent between the last two checkpoints' beginnings
        long lead;                       // the latest member's time less its message's
        Spot(long at) { from = at; to = Math.min(at + SPOT_MS, Records.MAX_SAFE); last = at; }
    }

    /** A session event that may not have reached Kafka. */
    private static final class Waiting {
        final Records.Out record;
        final boolean added;             // an end that the NBIRTH of another connection wrote
        long number;                     // 0 until it is sent; negative when added, so that no checkpoint waits for it
        Waiting(Records.Out record, boolean added) { this.record = record; this.added = added; }
    }

    /** {@code twin}: sessions of more than one {@code bdSeq} were born in its millisecond. */
    private record Born(Key key, boolean twin) {}

    private record Checkpoint(long number, Map<Key, BridgeCore.Open> open) {}

    private final SessionStoreFile file;
    private final Records.Topics topics;
    private final Map<Key, Session> sessions = new LinkedHashMap<>();
    private final Map<String, List<BridgeCore.OpenGap>> gaps = new LinkedHashMap<>();   // by edge
    private final Map<String, Born> born = new HashMap<>();   // by edge and device, the session last born; kept over a restart, as the engine keeps its birth
    private final List<Waiting> waiting = new ArrayList<>();
    private final Deque<Waiting> unsent = new ArrayDeque<>();
    private final ConcurrentSkipListSet<Long> unacknowledged = new ConcurrentSkipListSet<>();
    private long sent, writes, lastCheckpoint = Long.MIN_VALUE;
    private Checkpoint checkpoint;
    private ObjectNode filed;            // what the file has
    private Map<String, Object> recovered = Map.of();

    SessionStore(SessionStoreFile file, Records.Topics topics) { this.file = file; this.topics = topics; }

    /** Ends what the last run left open and waits until Kafka has all of it; the store is empty then. A crash on the way leaves the
     *  store as it was, and the next start writes the same records again. */
    void recover(Sink sink, RunRecord run, Consumer<Emitted.SessionEvent> told) throws IOException {
        JsonNode s = file.read();
        List<Records.Out> again = new ArrayList<>();
        List<Emitted.SessionEvent> events = new ArrayList<>();
        int open = 0;
        if (s != null) {
            for (JsonNode w : s.get("waiting")) again.add(new Records.Out(topics.sessions(), w.get("key").textValue(), w.get("value").textValue().getBytes(StandardCharsets.UTF_8), Map.of()));
            Map<Key, Long> from = new HashMap<>();
            for (JsonNode x : s.get("sessions")) {
                Key k = key(x);
                long at = x.get("from").longValue();
                if (x.has("twin") && at <= k.birth) {   // the birth before, in the same millisecond, would close this end where it starts
                    events.add(new BridgeCore.OpenGap(k.edge, k.device, k.birth, k.bdSeq, x.get("atSeq").longValue(), 0, at, null).end(k.birth));
                    at = Math.min(k.birth + 1, Records.MAX_SAFE);
                }
                from.put(k, at);
            }
            for (JsonNode x : s.get("born")) born.put(x.get("edge").textValue() + "/" + x.get("device").textValue(), new Born(key(x), x.get("twin").booleanValue()));
            for (JsonNode g : s.get("gaps")) {
                Key k = key(g);
                Emitted.SessionEvent e = new BridgeCore.OpenGap(k.edge, k.device, k.birth, k.bdSeq, g.get("atSeq").longValue(), g.get("missing").longValue(),
                    g.get("from").longValue(), g.has("to") ? g.get("to").longValue() : null).end(from.getOrDefault(k, g.get("from").longValue()));
                events.add(e);
            }
            for (JsonNode x : s.get("sessions")) for (JsonNode p : x.get("spots")) {
                Key k = key(x);
                events.add(new BridgeCore.OpenGap(k.edge, k.device, k.birth, k.bdSeq, x.get("atSeq").longValue(), 0, p.get(0).longValue(), null).end(p.get(1).longValue()));
            }
            for (JsonNode x : s.get("sessions")) {
                Key k = key(x);
                events.add(BridgeCore.downEvent(k.edge, k.device, k.birth, k.bdSeq, x.get("atSeq").longValue(), from.get(k)));
                open++;
            }
        }
        for (Records.Out r : again) { sink.send(r); run.written(r); }
        for (Emitted.SessionEvent e : events) {
            Records.Out r = Records.encode(e, topics);
            sink.send(r);
            run.written(r);
            if (told != null) told.accept(e);
        }
        sink.flush();
        recovered = Map.of("events", again.size(), "gaps", events.size() - open, "sessions", open);
        write();
    }

    /** Before the records of one frame are sent: {@code records} are the core's for it, {@code edges} the edges it can have changed. */
    void before(Set<String> edges, List<Emitted> records, BridgeCore core) {
        boolean changed = false, added = false;
        long end = sent + records.size();
        for (String edge : edges) {
            Set<Key> open = new HashSet<>();
            for (BridgeCore.Open o : core.open(edge)) {
                Key k = new Key(o.edge(), o.device(), o.birth(), o.bdSeq());
                open.add(k);
                Session s = sessions.get(k);
                if (s == null) { sessions.put(k, new Session(edge, o.atSeq(), o.from())); changed = true; }
                else if (s.over) {   // born again in the same millisecond: the engine takes both for one session
                    s.over = false;
                    if (o.from() < s.from) { s.from = o.from(); changed = true; }
                }
            }
            sessions.forEach((k, s) -> { if (s.edgeKey.equals(edge) && !open.contains(k)) s.over = true; });   // its end is among the records
            List<BridgeCore.OpenGap> g = core.openGaps(edge);
            if (!g.equals(gaps.getOrDefault(edge, List.of()))) changed = true;
            if (g.isEmpty()) gaps.remove(edge); else gaps.put(edge, g);
        }
        for (Emitted e : records) {
            if (e instanceof Emitted.SessionEvent s) {
                Waiting w = new Waiting(Records.encode(s, topics), core.endedByNextBirth(s));
                waiting.add(w);
                unsent.add(w);
                if (w.added) { added = true; continue; }
                changed = true;
                if (s.birthPublishTs() == null) continue;
                Key k = new Key(s.edge(), s.device(), s.birthPublishTs(), s.bdSeq());
                Session x = sessions.get(k);
                if (x != null) x.last = end;
                if (!s.kind().equals("session-up")) continue;
                Born was = born.get(s.edge() + "/" + s.device());
                boolean twin = was != null && was.key.birth == k.birth && (was.twin || !was.key.equals(k));
                born.put(s.edge() + "/" + s.device(), new Born(k, twin));
                if (x != null && twin) x.twin = true;
            } else if (e instanceof Emitted.ProcessMessage m) {
                Key k = new Key(m.edge(), m.device(), m.birthPublishTs(), m.bdSeq());
                if (m.eventTime() == null) {
                    if (sessions.containsKey(k)) sessions.get(k).last = end;
                    continue;
                }
                long at = Math.min(m.eventTime(), m.publishTs());   // the next birth is not before this message, so an end here closes
                Session s = sessions.get(k);
                if (s == null) {   // a late record of a session that is over
                    sessions.put(k, s = new Session(edges.iterator().next(), m.seq(), at));
                    s.over = true;
                    changed = true;
                } else if (at < s.from) { s.from = at; changed = true; }
                s.later = Math.min(s.later, at);
                s.last = end;
                s.latest.clear();
                for (Emitted.Member x : m.members()) if (x.sourceTs() != null) {
                    long t = x.sourceTs();
                    if (t < s.from || t < at - SPOT_MS || t >= m.publishTs() || s.twin || s.over) changed |= spot(s, t, m.publishTs());
                    else s.later = Math.min(s.later, t);
                }
            }
        }
        if (changed) write(); else if (added) writeWaiting();
    }

    /** Whether the store must be written for a member at {@code t}. */
    private boolean spot(Session s, long t, long now) {
        Spot p = null;
        for (Spot x : s.spots) if (t >= x.from && t <= x.to) p = x;
        boolean fresh = p == null;
        if (fresh) {
            s.spots.add(p = new Spot(t));
            // One write for all: in its next message a device will be as far ahead or behind as in its last.
            for (Session o : sessions.values()) if (!o.over) for (Spot x : o.latest) x.to = Math.max(x.to, Math.min(Math.min(now + x.lead + SPOT_MS, x.last + SPOT_MAX_MS), Records.MAX_SAFE));
        }
        p.last = Math.max(p.last, t);
        p.since = Math.min(p.since, t);
        p.lead = t - now;
        s.latest.add(p);
        return fresh;
    }

    /** One record is sent; what it returns is to run when Kafka has acknowledged it. */
    Runnable sending(Emitted e) {
        Waiting w = e instanceof Emitted.SessionEvent ? unsent.remove() : null;
        long n = w != null && w.added ? -++sent : ++sent;
        unacknowledged.add(n);
        if (w != null) w.number = n;
        return () -> unacknowledged.remove(n);
    }

    /** Moves the sessions' {@code from} up to what they have now, once everything sent by now is acknowledged. */
    void tick(long now, BridgeCore core) {
        if (checkpoint == null) {
            if (lastCheckpoint != Long.MIN_VALUE && now - lastCheckpoint < CHECKPOINT_MS && now >= lastCheckpoint) return;
            lastCheckpoint = now;
            begin(core);
        }
        if (acknowledged(checkpoint.number)) complete();
    }

    /** The end of a run that stops in order: everything is acknowledged. */
    void stop(BridgeCore core) {
        begin(core);
        for (Session s : sessions.values()) { s.spots.clear(); s.latest.clear(); }
        complete();
        write();
    }

    private void begin(BridgeCore core) {
        Map<Key, BridgeCore.Open> open = new HashMap<>();
        for (String edge : core.edges()) for (BridgeCore.Open o : core.open(edge)) open.put(new Key(o.edge(), o.device(), o.birth(), o.bdSeq()), o);
        for (Session s : sessions.values()) {
            s.later = Long.MAX_VALUE;
            for (Spot p : s.spots) { p.before = p.since != NONE; p.since = NONE; }
        }
        checkpoint = new Checkpoint(sent, open);
    }

    private void complete() {
        boolean changed = false;
        for (Map.Entry<Key, BridgeCore.Open> x : checkpoint.open.entrySet()) {
            Session s = sessions.get(x.getKey());
            if (s == null) continue;
            long from = Math.min(x.getValue().from(), s.later);
            if (from != s.from || x.getValue().atSeq() != s.atSeq) changed = true;
            s.from = from;
            s.atSeq = x.getValue().atSeq();
        }
        for (Session s : sessions.values()) {
            changed |= s.spots.removeIf(p -> p.since == NONE && !p.before && !s.latest.contains(p));
            for (Spot p : s.spots) p.from = Math.min(p.since, p.last);   // written with the next change: too early does no harm
        }
        changed |= sessions.values().removeIf(s -> s.over && acknowledged(s.last));
        Set<Boolean> gone = new HashSet<>();   // of each kind; each event is looked at once, because it can be acknowledged meanwhile
        waiting.removeIf(w -> w.number != 0 && !unacknowledged.contains(w.number) && (gone.add(w.added) || true));
        changed |= gone.contains(false);
        checkpoint = null;
        if (changed) write(); else if (!gone.isEmpty()) writeWaiting();
    }

    private boolean acknowledged(long number) {
        Long first = unacknowledged.ceiling(0L);
        return first == null || first > number;
    }

    private void write() {
        waiting.removeIf(w -> w.number != 0 && !unacknowledged.contains(w.number));
        ObjectNode n = JSON.createObjectNode();
        ArrayNode g = n.putArray("gaps"), s = n.putArray("sessions");
        for (List<BridgeCore.OpenGap> l : gaps.values()) for (BridgeCore.OpenGap x : l) {
            ObjectNode o = put(g.addObject(), new Key(x.edge(), x.device(), x.birth(), x.bdSeq())).put("atSeq", x.atSeq()).put("missing", x.missing()).put("from", x.from());
            if (x.to() != null) o.put("to", x.to());
        }
        for (Map.Entry<Key, Session> x : sessions.entrySet()) {
            ObjectNode o = put(s.addObject(), x.getKey()).put("atSeq", x.getValue().atSeq).put("from", x.getValue().from);
            if (x.getValue().twin && !x.getValue().over) o.put("twin", true);
            ArrayNode p = o.putArray("spots");
            for (Spot y : x.getValue().spots) p.addArray().add(y.from).add(y.to);
        }
        ArrayNode b = n.putArray("born");
        for (Born x : born.values()) put(b.addObject(), x.key).put("twin", x.twin);
        filed = n;
        writeWaiting();
    }

    /** Writes the file with the events that wait now and the rest as it is. */
    private void writeWaiting() {
        ArrayNode w = filed.putArray("waiting");
        for (Waiting x : waiting) w.addObject().put("key", x.record.key()).put("value", new String(x.record.value(), StandardCharsets.UTF_8));
        try { file.write(filed); } catch (IOException e) { throw new UncheckedIOException("the session store cannot be written", e); }
        writes++;
    }

    private static ObjectNode put(ObjectNode o, Key k) { return o.put("edge", k.edge).put("device", k.device).put("birthPublishTs", k.birth).put("bdSeq", k.bdSeq); }
    private static Key key(JsonNode n) { return new Key(n.get("edge").textValue(), n.get("device").textValue(), n.get("birthPublishTs").longValue(), n.get("bdSeq").longValue()); }

    /** For the run record: what the start wrote for the run before, and how often the file was written. */
    Map<String, Object> record() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("recovered", new java.util.TreeMap<>(recovered));
        m.put("writes", writes);
        m.put("openSessions", sessions.size());
        return m;
    }
}
