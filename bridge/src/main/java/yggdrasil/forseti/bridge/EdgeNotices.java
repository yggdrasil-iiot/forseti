package yggdrasil.forseti.bridge;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.SerializableString;
import com.fasterxml.jackson.core.io.CharacterEscapes;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Tells a person, while the bridge runs, whose data it refuses. Two lines, each a prefix and a JSON object:
 *
 *  <ul><li>{@code [BRIDGE] no-birth}: a state, exactly the core's: no observed birth covers the edge. First {@link #FIRST_MS} after the
 *  first refusal, then every {@link #AGAIN_MS}, and once when it ends, by an NBIRTH ({@code birth}) or an NDEATH ({@code death}). Only a
 *  DBIRTH or DDEATH whose NBIRTH came within the first time leaves no line.
 *  <li>{@code [BRIDGE] refused}: a count, never a verdict: what was refused of an edge that has a birth, because of the session it names
 *  or because its NBIRTH cannot be used, and what was written of the edge in the same time. The core has no state that says such an edge
 *  is broken or well again, and one late message looks the same as the first of many, so the line gives the numbers only.</ul>
 *
 *  <p>Only refusals because of a session are counted; a message refused for its content is on the dead-letter like before.
 *
 *  <p>It asks no edge for anything and changes no record: it reads what the core returned for a frame. Driven by the pipeline's thread.
 *  Times to wait are of a clock that never steps; the times in a line are the receipt times of the frames. */
final class EdgeNotices {
    static final long FIRST_MS = 15_000, AGAIN_MS = 300_000;
    /** How many edges each of the two lines follows, how many devices a line names, and the longest name of a device it takes. */
    static final int EDGES = 1_000, DEVICES = 5, NAME = 256;
    /** Of how many devices of an edge it counts what was written. */
    static final int COUNTED = 50;
    private static final long NEVER = Long.MAX_VALUE;

    /** Refused because of the session the message belongs to. */
    private static final Set<String> SESSION = Set.of(BridgeCore.BIRTHLESS, BridgeCore.MISSING_BIRTH, BridgeCore.EARLIER_BIRTH, BridgeCore.DEVICE_DEAD);
    /** An NBIRTH that opened nothing. One that opened a birth can come with another reason (no-device, repeat-death). */
    private static final Set<String> NBIRTH = Set.of(BridgeCore.MALFORMED, BridgeCore.ALIAS_ONLY, BridgeCore.EARLIER_BIRTH);

    private final LongSupplier clock;
    private final Consumer<String> out;
    private final Map<String, NoBirth> noBirth = new LinkedHashMap<>();
    private final Map<String, Refused> refused = new LinkedHashMap<>();
    private final Limit noBirthLimit = new Limit("no-birth"), refusedLimit = new Limit("refused");
    private long next = NEVER;      // no line is due before it
    private boolean lost;           // the connection was lost and no frame has come since

    /** @param clock milliseconds of a clock that never steps */
    EdgeNotices(LongSupplier clock, Consumer<String> out) { this.clock = clock; this.out = out; }

    /** What was counted, since the edge lost its birth or for one line. */
    private static final class Tally {
        final Map<String, Map<String, Long>> reasons = new TreeMap<>();   // reason, then message type
        final Map<String, Long> devices = new LinkedHashMap<>();          // the first ones refused
        final Map<String, Long> wrote = new LinkedHashMap<>();            // of each device, refused or not: which will be is not known yet
        boolean moreDevices, moreWrote;
        long total, written;
        Long first, last;

        void refused(SparkplugTopic t, String reason, long receivedAt) {
            total++;
            reasons.computeIfAbsent(reason, k -> new TreeMap<>()).merge(t.type(), 1L, Long::sum);
            if (first == null) first = receivedAt;
            last = receivedAt;
            if (t.device() == null) return;
            if (count(devices, t.device(), DEVICES)) return;
            moreDevices = true;
        }
        void written(String device) {
            written++;
            if (!count(wrote, device, COUNTED) && device.length() <= NAME) moreWrote = true;   // no line names a longer one
        }
        private static boolean count(Map<String, Long> m, String device, int most) {
            if (!m.containsKey(device) && (m.size() >= most || device.length() > NAME)) return false;
            m.merge(device, 1L, Long::sum);
            return true;
        }
        boolean has(String type) { return reasons.values().stream().anyMatch(m -> m.containsKey(type)); }
        boolean data() { return has("DDATA") || has("NDATA"); }
        /** Whether anything but a DBIRTH or DDEATH that only waits for its NBIRTH was refused. */
        boolean telling() {
            return data() || has("NBIRTH") || reasons.containsKey(BridgeCore.EARLIER_BIRTH) || reasons.containsKey(BridgeCore.DEVICE_DEAD);
        }
        void put(Map<String, Object> m) {
            m.put("refused", total);
            m.put("reasons", reasons);
            m.put("written", written);
            m.put("firstRefusedAt", first);
            m.put("lastRefusedAt", last);
            List<Object> l = new ArrayList<>();
            devices.forEach((d, n) -> {
                Map<String, Object> x = new LinkedHashMap<>();
                x.put("device", d);
                x.put("refused", n);
                x.put("written", wrote.containsKey(d) ? wrote.get(d) : moreWrote ? null : Long.valueOf(0));   // null: not counted
                l.add(x);
            });
            m.put("devices", l);
            m.put("moreDevices", moreDevices);
        }
    }

    /** Without the device, whose name can be long. */
    private static SparkplugTopic only(SparkplugTopic t) { return new SparkplugTopic(t.group(), null, t.edge(), null); }

    private static final class NoBirth {
        final SparkplugTopic edge;
        final long since;
        final boolean incomplete;   // opened while the limit had been passed: what came before may be missing
        final Tally tally = new Tally();
        long due = NEVER, told;     // told: the total of the last line
        boolean line;
        NoBirth(SparkplugTopic t, long since, boolean incomplete) { edge = only(t); this.since = since; this.incomplete = incomplete; }
    }

    private static final class Refused {
        final SparkplugTopic edge;
        Tally tally = new Tally();
        long due;
        boolean nbirth;             // the line before counted a refused NBIRTH
        Refused(SparkplugTopic t, long due) { edge = only(t); this.due = due; }
    }

    /** One line when the edges of a kind reach their limit, and again only after there has been room for some time. */
    private final class Limit {
        final String kind;
        boolean passed, ever;
        long data, other;           // refusals that no line counts
        Limit(String kind) { this.kind = kind; }
        void missed(SparkplugTopic t) { if (data(t)) data++; else other++; }
        void pass(SparkplugTopic t) {
            if (!passed) {
                Map<String, Object> m = edge(t);
                m.put("kind", kind);
                m.put("limit", EDGES);
                line("notices-full", m);
            }
            passed = ever = true;
        }
        void room(int size) { if (passed && size < EDGES * 9 / 10) over(); }
        /** Says what was missed, once there is room again or at the end. */
        void over() {
            if (passed) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("kind", kind);
                m.put("missedData", data);
                m.put("missedOther", other);
                line("notices-missed", m);
            }
            passed = false;
            data = other = 0;
        }
    }

    /** After the core took {@code f} and returned {@code records}, before anything else is given to the core. */
    void after(Frame f, List<Emitted> records, BridgeCore core) {
        SparkplugTopic t = SparkplugTopic.parse(f.topic());
        if (t != null && t.edge() != null) edge(t, f, records, core);
    }

    /** A frame came, also one that an input stage holds, so the bridge is subscribed again: an edge that says nothing now is silent, not
     *  unheard. */
    void received() {
        if (!lost) return;
        lost = false;
        for (NoBirth x : noBirth.values()) if (x.tally.total == 0 && !x.line) due(x, clock.getAsLong() + FIRST_MS);
    }

    private void edge(SparkplugTopic t, Frame f, List<Emitted> records, BridgeCore core) {
        boolean without = core.withoutBirth(t.edgeKey());
        NoBirth open = noBirth.get(t.edgeKey());
        if (open == null && without) open = open(t);
        if (open != null && !without) {
            noBirth.remove(t.edgeKey());
            boolean birth = t.type().equals("NBIRTH");
            boolean waited = birth && clock.getAsLong() < open.due && !open.tally.telling();   // in time, and nothing but the wait for it
            if (open.line || (open.tally.total > 0 && !waited)) tell(open, birth ? "birth" : "death");
            noBirthLimit.room(noBirth.size());
            open = null;
        }
        if (noBirthLimit.ever && !without && (t.type().equals("NBIRTH") || t.type().equals("NDEATH")) && core.countWithoutBirth() == noBirth.size())
            noBirthLimit.ever = false;   // every one is followed again
        for (Emitted e : records) {
            if (e instanceof Emitted.ProcessMessage m) {
                if (open != null) open.tally.written(m.device());
                Refused r = refused.get(t.edgeKey());
                if (r != null) r.tally.written(m.device());
            } else if (e instanceof Emitted.DeadLetter d && (t.type().equals("NBIRTH") ? NBIRTH : SESSION).contains(d.reason())) {
                if (!without) refuse(t, d.reason(), f.receivedAt());
                else if (open != null) {
                    open.tally.refused(t, d.reason(), f.receivedAt());
                    if (open.tally.total == 1) due(open, clock.getAsLong() + FIRST_MS);   // later ones do not put it off
                } else noBirthLimit.missed(t);
            }
        }
    }

    /** After the core closed every session because the bridge lost its connection. An edge with no refusal yet waits for the next frame. */
    void connectionLost(BridgeCore core) {
        lost = true;
        for (String key : core.edgesWithoutBirth()) {
            NoBirth x = noBirth.get(key);
            if (x == null) {
                int i = key.indexOf('/');
                x = open(new SparkplugTopic(key.substring(0, i), null, key.substring(i + 1), null));
            }
            if (x != null && x.tally.total == 0) x.due = NEVER;
        }
    }

    /** Writes what is due; called often, also while frames keep coming. */
    void tick() {
        long now = clock.getAsLong();
        if (now < next) return;
        next = NEVER;
        for (NoBirth x : noBirth.values()) {
            if (now >= x.due) {
                tell(x, null);
                x.due = x.tally.total == 0 ? NEVER : now + AGAIN_MS;   // silence is told once
            }
            next = Math.min(next, x.due);
        }
        for (Iterator<Refused> i = refused.values().iterator(); i.hasNext(); ) {
            Refused x = i.next();
            if (now >= x.due) {
                if (x.tally.total == 0) { i.remove(); continue; }
                tell(x);
                x.nbirth = x.tally.has("NBIRTH");
                x.tally = new Tally();
                x.due = now + AGAIN_MS;
            }
            next = Math.min(next, x.due);
        }
        refusedLimit.room(refused.size());
    }

    /** The end of a run: what no line has counted yet. A stop ends no state, so there is none that says so. */
    void finish() {
        for (NoBirth x : noBirth.values()) if (x.tally.total > x.told) tell(x, null);
        for (Refused x : refused.values()) if (x.tally.total > 0) { tell(x); x.tally = new Tally(); }
        noBirthLimit.over();
        refusedLimit.over();
    }

    /** They ended with a failure. Says so if it still can. */
    void failed(RuntimeException e) {
        try { out.accept("[BRIDGE] no more notices of refused data: " + e.getClass().getName()); } catch (RuntimeException ignored) { /* the records go on */ }
    }

    private NoBirth open(SparkplugTopic t) {
        if (noBirth.size() >= EDGES) { noBirthLimit.pass(t); return null; }
        NoBirth x = new NoBirth(t, clock.getAsLong(), noBirthLimit.ever);
        noBirth.put(t.edgeKey(), x);
        return x;
    }

    private void refuse(SparkplugTopic t, String reason, long receivedAt) {
        long soon = clock.getAsLong() + FIRST_MS;
        Refused x = refused.get(t.edgeKey());
        if (x == null) {
            if (refused.size() >= EDGES && !(data(t) && makeRoom())) { refusedLimit.pass(t); refusedLimit.missed(t); return; }
            refused.put(t.edgeKey(), x = new Refused(t, soon));
        }
        // The first refused NBIRTH after a line that had none is news: it does not wait for the rest of the five minutes.
        if (t.type().equals("NBIRTH") && !x.nbirth && !x.tally.has("NBIRTH")) x.due = Math.min(x.due, soon);
        x.tally.refused(t, reason, receivedAt);
        next = Math.min(next, x.due);
    }

    private static boolean data(SparkplugTopic t) { return t.type().equals("DDATA") || t.type().equals("NDATA"); }

    /** Lets go of the oldest edge of which no data was refused, with its line. */
    private boolean makeRoom() {
        for (Iterator<Refused> i = refused.values().iterator(); i.hasNext(); ) {
            Refused x = i.next();
            if (x.tally.data()) continue;
            if (x.tally.total > 0) tell(x);
            i.remove();
            return true;
        }
        return false;
    }

    private void due(NoBirth x, long at) { x.due = at; next = Math.min(next, at); }

    /** @param end how the state ended, or null while it lasts */
    private void tell(NoBirth x, String end) {
        Map<String, Object> m = edge(x.edge);
        m.put("state", end == null ? "open" : "ended");
        if (end != null) m.put("end", end);
        m.put("elapsedMs", clock.getAsLong() - x.since);
        m.put("added", x.tally.total - x.told);
        x.tally.put(m);
        if (x.incomplete) m.put("incomplete", true);
        x.told = x.tally.total;
        x.line = true;
        line("no-birth", m);
    }

    private void tell(Refused x) {
        Map<String, Object> m = edge(x.edge);
        x.tally.put(m);
        line("refused", m);
    }

    private static Map<String, Object> edge(SparkplugTopic t) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("group", t.group());
        m.put("edge", t.edge());
        return m;
    }

    private void line(String kind, Map<String, Object> m) {
        try { out.accept("[BRIDGE] " + kind + " " + visible(JSON.writeValueAsString(m))); }
        catch (JsonProcessingException e) { throw new UncheckedIOException(e); }
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    static {
        // A name is whatever a topic says. Runners look for "[BRIDGE] session ..." anywhere in the log, so no name may spell it.
        JSON.getFactory().setCharacterEscapes(new CharacterEscapes() {
            private final int[] ascii = standardAsciiEscapesForJSON();
            { ascii['['] = ESCAPE_STANDARD; }
            @Override public int[] getEscapeCodesForAscii() { return ascii; }
            @Override public SerializableString getEscapeSequence(int ch) { return null; }
        });
    }

    /** {@code s} on one line: control characters and the separators some readers break a line at as {@code \}{@code uXXXX}. */
    static String visible(String s) {
        StringBuilder b = null;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean hide = Character.isISOControl(c) || c == '\u2028' || c == '\u2029';
            if (hide && b == null) b = new StringBuilder(s.substring(0, i));
            if (b == null) continue;
            if (hide) b.append(String.format("\\u%04X", (int) c)); else b.append(c);
        }
        return b == null ? s : b.toString();
    }

    /** A name in a {@code [BRIDGE] session} line: as it is, unless it has a control character or spells the prefix itself. */
    static String name(String s) { return s == null ? "null" : visible(s).replace("[BRIDGE]", "\\u005BBRIDGE]"); }
}
