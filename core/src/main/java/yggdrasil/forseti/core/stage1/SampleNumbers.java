package yggdrasil.forseti.core.stage1;

import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import yggdrasil.forseti.core.segment.TrackedMap;
import yggdrasil.forseti.core.stage1.Coverage.Interval;

/** The sample numbers of rule sheet S12 (Q-wire v2: {@code sampleStream}, {@code sampleSeq}) and what they prove per device. Muninn
 *  numbers every read, so two numbers of one stream with every number between them delivered prove that nothing read between them is
 *  missing, however late it came; a missing number proves a loss, wherever the bridge's {@code seq-gap} put it. The proof of a device is
 *  derived from its stored numbers and kept until one of them changes; it is not serialized. */
final class SampleNumbers {
    /** What one message says about its number: the source times of its samples that are in no conflict, by metric; {@code untimed} when
     *  it had no source time at all. {@code session} is the session it belongs to: a definition-changed session proves nothing. */
    static final class Claim {
        final String session;
        boolean untimed;
        final TreeMap<String, Long> samples = new TreeMap<>();
        Claim(String session, boolean untimed) { this.session = session; this.untimed = untimed; }
    }

    /** One number of a device's stream with the claims of the messages that carried it, by message identity. {@code at}: the first
     *  message's largest sourceTs, or its publishTs when untimed. */
    static final class Number {
        final String device, stream;
        final long seq, at;
        final TreeMap<String, Claim> claims = new TreeMap<>();
        Number(String device, String stream, long seq, long at) { this.device = device; this.stream = stream; this.seq = seq; this.at = at; }
    }

    /** What a device's numbers prove. {@code streams}: per stream the numbers that were delivered with one time, and that time ({@code
     *  null}: untimed); a number with two times is void and absent. {@code delivered} is disjoint and sorted, {@code lost} sorted. */
    record Evidence(Map<String, TreeMap<Long, Long>> streams, List<Interval> delivered, List<Interval> lost) {
        /** Whether every number from {@code a} to {@code b} was delivered (one stream, a before b). */
        boolean unbroken(String streamA, long a, String streamB, long b) {
            if (!streamA.equals(streamB) || a >= b) return false;
            TreeMap<Long, Long> s = streams.get(streamA);
            return s != null && s.containsKey(a) && s.containsKey(b) && s.subMap(a, true, b, true).size() == b - a + 1;
        }
    }
    static final Evidence NONE = new Evidence(Map.of(), List.of(), List.of());

    private final TrackedMap<Number> byKey;
    private final Supplier<Set<String>> definitionChanged;
    private final Map<String, Evidence> derived = new HashMap<>();

    /** {@code definitionChanged}: the session keys whose messages are refused (S8). */
    SampleNumbers(TrackedMap<Number> byKey, Supplier<Set<String>> definitionChanged) { this.byKey = byKey; this.definitionChanged = definitionChanged; }

    /** A session event was admitted: the definition-changed sessions may differ. */
    void sessionsChanged() { derived.clear(); }

    static String key(String device, String stream, long seq) { return device + "\u0000" + stream + "\u0000" + String.format(Locale.ROOT, "%016d", seq); }

    boolean isEmpty() { return byKey.isEmpty(); }
    int size() { return byKey.size(); }
    Set<String> segmentIds() { return byKey.segmentIds(); }
    SortedMap<String, Number> entries(String segment) { return byKey.entries(segment); }
    void forEach(BiConsumer<String, Number> f) { byKey.forEach(f); }
    void put(String key, Number n) { byKey.put(key, n); derived.remove(n.device); }

    /** The devices with a stored number. */
    SortedSet<String> devices() {
        TreeSet<String> d = new TreeSet<>();
        for (String k = byKey.isEmpty() ? null : byKey.asMap().firstKey(); k != null; k = byKey.asMap().ceilingKey(d.last() + "\u0001")) d.add(k.substring(0, k.indexOf('\u0000')));
        return d;
    }

    private Number of(String device, String stream, long seq, long at) {
        return byKey.computeIfAbsent(key(device, stream, seq), k -> new Number(device, stream, seq, at));
    }
    private void changed(Number n) { byKey.touch(key(n.device, n.stream, n.seq)); derived.remove(n.device); }

    /** A message without any source time: its number counts, its time proves nothing. */
    void untimed(String device, String stream, long seq, long publishTs, String message, String session) {
        Number n = of(device, stream, seq, publishTs);
        Claim c = n.claims.computeIfAbsent(message, k -> new Claim(session, false));
        if (!c.untimed) { c.untimed = true; changed(n); }
    }

    /** One sample of a numbered message, {@code at} the message's largest sourceTs. */
    void sample(String device, String stream, long seq, long at, String message, String session, String metric, long sourceTs) {
        Number n = of(device, stream, seq, at);
        if (!Objects.equals(n.claims.computeIfAbsent(message, k -> new Claim(session, false)).samples.put(metric, sourceTs), sourceTs)) changed(n);
    }
    /** The sample came into conflict: it proves nothing any more. */
    void withdraw(String device, String stream, long seq, String message, String metric) {
        String k = key(device, stream, seq);
        Claim c = byKey.containsKey(k) ? byKey.get(k).claims.get(message) : null;
        if (c != null && c.samples.remove(metric) != null) changed(byKey.get(k));
    }

    Evidence of(String device, long maxMissing, long period) {
        if (byKey.isEmpty()) return NONE;
        Evidence e = derived.get(device);
        if (e == null) derived.put(device, e = derive(byKey.asMap().subMap(device + "\u0000", true, device + "\u0001", false).values(), definitionChanged.get(), maxMissing, period));
        return e;
    }

    private static Evidence derive(Collection<Number> numbers, Set<String> definitionChanged, long maxMissing, long period) {
        Map<String, Integer> uses = new HashMap<>();   // a message that came with two numbers proves neither
        for (Number n : numbers) for (String m : n.claims.keySet()) uses.merge(m, 1, Integer::sum);
        Map<String, TreeMap<Long, Long>> streams = new TreeMap<>();
        for (Number n : numbers) {
            Set<Long> times = new HashSet<>();   // null: untimed
            n.claims.forEach((m, c) -> {
                if (uses.get(m) > 1 || definitionChanged.contains(c.session)) return;
                if (c.untimed) times.add(null);
                if (!c.samples.isEmpty()) times.add(Collections.max(c.samples.values()));
            });
            if (times.size() == 1) streams.computeIfAbsent(n.stream, k -> new TreeMap<>()).put(n.seq, times.iterator().next());
        }
        List<Interval> covers = new ArrayList<>(), lost = new ArrayList<>(), spans = new ArrayList<>();
        for (TreeMap<Long, Long> s : streams.values()) {
            long previous = 0, lastSeq = 0, lastTs = 0, min = Long.MAX_VALUE, max = Long.MIN_VALUE;
            boolean broken = false, timed = false;
            for (Map.Entry<Long, Long> e : s.entrySet()) {
                long q = e.getKey();
                if (timed && q != previous + 1) broken = true;
                previous = q;
                if (e.getValue() == null) continue;
                long t = e.getValue();
                if (timed) {
                    if (broken) lost.add(new Interval(Math.min(lastTs, t) + 1, Math.max(lastTs, t)));   // a number between them is missing or void
                    else if (lastTs <= t && t - lastTs <= (q - lastSeq + maxMissing) * period) covers.add(new Interval(lastTs, t + 1));
                }
                timed = true; broken = false; lastSeq = q; lastTs = t;
                min = Math.min(min, t); max = Math.max(max, t);
            }
            if (timed) spans.add(new Interval(min, max));
        }
        Comparator<Interval> order = Comparator.comparingLong(Interval::start).thenComparingLong(Interval::end);
        spans.sort(order);
        long end = Long.MAX_VALUE;   // the latest time of the streams before
        for (Interval x : spans) {
            if (end != Long.MAX_VALUE) lost.add(new Interval(end + 1, x.start()));
            end = end == Long.MAX_VALUE ? x.end() : Math.max(end, x.end());
        }
        lost.removeIf(x -> x.start() >= x.end());
        lost.sort(order);
        covers.sort(order);
        List<Interval> delivered = new ArrayList<>();
        for (Interval x : covers) {
            Interval last = delivered.isEmpty() ? null : delivered.get(delivered.size() - 1);
            if (last != null && x.start() <= last.end()) delivered.set(delivered.size() - 1, new Interval(last.start(), Math.max(last.end(), x.end())));
            else delivered.add(x);
        }
        return new Evidence(streams, List.copyOf(delivered), List.copyOf(lost));
    }

    /** Drops what cannot change the proof of the time from {@code from} on. Of a stream with a time at or after it, the last timed number
     *  before the first such number stays, with everything after it: what lies between them is proved or lost by both. Of the streams
     *  that ended before, only the latest one stays, from its last timed number on: it bounds what was lost before the next stream, and
     *  it may go on. A void number is no bound: it has no time. */
    void prune(long from, long maxMissing, long period) {
        Set<String> gone = new HashSet<>();
        for (String device : devices()) {
            Evidence e = of(device, maxMissing, period);
            String latest = null;
            long latestTs = Long.MIN_VALUE;
            Map<String, Long> last = new HashMap<>();      // stream -> the last timed number before `from`, or before the first one after it
            Set<String> goesOn = new HashSet<>();
            for (Map.Entry<String, TreeMap<Long, Long>> x : e.streams().entrySet()) for (Map.Entry<Long, Long> n : x.getValue().entrySet()) {
                if (n.getValue() == null) continue;
                if (n.getValue() >= from) goesOn.add(x.getKey());
                else if (!goesOn.contains(x.getKey())) last.put(x.getKey(), n.getKey());
            }
            for (Map.Entry<String, TreeMap<Long, Long>> x : e.streams().entrySet()) if (!goesOn.contains(x.getKey()))
                for (Long t : x.getValue().values()) if (t != null && t > latestTs) { latestTs = t; latest = x.getKey(); }
            for (Number n : byKey.asMap().subMap(device + "\u0000", true, device + "\u0001", false).values()) {
                boolean stays = goesOn.contains(n.stream) || n.stream.equals(latest) ? n.at >= from || n.seq >= last.getOrDefault(n.stream, Long.MIN_VALUE) : n.at >= from;
                if (!stays) gone.add(key(n.device, n.stream, n.seq));
            }
        }
        if (gone.isEmpty()) return;
        byKey.removeIf((k, n) -> gone.contains(k));
        derived.clear();
    }
}
