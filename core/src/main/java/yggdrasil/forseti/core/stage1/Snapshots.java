package yggdrasil.forseti.core.stage1;

import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import yggdrasil.forseti.core.segment.TrackedMap;

/** The stored snapshots of rule sheet P1 ({@code plc-stamped}), by message key, with an index of the valid ones per equipment that
 *  {@link PlcStamped#derive} reads instead of sorting every stored snapshot again for every message. The index orders an equipment's
 *  valid snapshots by {@code (sourceTs, message key)}, the order P2 reads them in (message-key order, stably sorted by sourceTs), and
 *  keeps per visit ID the {@code VisitPresent=true} and {@code false} snapshots apart and the unit IDs seen. Valid snapshots of one
 *  equipment and sourceTs that contradict each other (another unit ID, visit ID or presence) are stored but not indexed: none of them
 *  counts. The index is derived: it is not serialized, and every change goes through {@link #put} and {@link #removeIf}. */
final class Snapshots {
    /** A valid snapshot's position in its equipment's P2 order. */
    record Pos(long ts, String key) implements Comparable<Pos> {
        public int compareTo(Pos o) { int c = Long.compare(ts, o.ts); return c != 0 ? c : key.compareTo(o.key); }
    }

    /** One equipment's valid snapshots: {@code at} holds every one by sourceTs, the other maps only those that nothing contradicts. */
    static final class Device {
        private final TreeMap<Long, TreeMap<String, Stage1State.Snapshot>> at = new TreeMap<>();
        final TreeMap<Pos, Stage1State.Snapshot> all = new TreeMap<>();
        /** By visit ID: the positions of {@code VisitPresent=true} snapshots, and of {@code false} ones. */
        final TreeMap<String, TreeSet<Pos>> present = new TreeMap<>(), absent = new TreeMap<>();
        /** By visit ID: how many snapshots carry each unit ID. */
        final TreeMap<String, TreeMap<String, Integer>> units = new TreeMap<>();

        private static boolean agree(Collection<Stage1State.Snapshot> g) {
            Stage1State.Snapshot a = null;
            for (Stage1State.Snapshot b : g) {
                if (a == null) a = b;
                else if (!a.unitId().equals(b.unitId()) || !a.visitId().equals(b.visitId()) || !a.present().equals(b.present())) return false;
            }
            return true;
        }

        void add(Pos p, Stage1State.Snapshot x) {
            TreeMap<String, Stage1State.Snapshot> g = at.computeIfAbsent(p.ts(), k -> new TreeMap<>());
            boolean agreed = agree(g.values());
            g.put(p.key(), x);
            if (agree(g.values())) index(p, x);
            else if (agreed) g.forEach((k, y) -> { if (!k.equals(p.key())) unindex(new Pos(p.ts(), k), y); });
        }
        void remove(Pos p, Stage1State.Snapshot x) {
            TreeMap<String, Stage1State.Snapshot> g = at.get(p.ts());
            boolean agreed = agree(g.values());
            g.remove(p.key());
            if (agreed) unindex(p, x);
            else if (agree(g.values())) g.forEach((k, y) -> index(new Pos(p.ts(), k), y));
            if (g.isEmpty()) at.remove(p.ts());
        }

        private void index(Pos p, Stage1State.Snapshot x) {
            all.put(p, x);
            (x.present() ? present : absent).computeIfAbsent(x.visitId(), k -> new TreeSet<>()).add(p);
            units.computeIfAbsent(x.visitId(), k -> new TreeMap<>()).merge(x.unitId(), 1, Integer::sum);
        }
        private void unindex(Pos p, Stage1State.Snapshot x) {
            all.remove(p);
            TreeMap<String, TreeSet<Pos>> m = x.present() ? present : absent;
            TreeSet<Pos> s = m.get(x.visitId());
            s.remove(p);
            if (s.isEmpty()) m.remove(x.visitId());
            TreeMap<String, Integer> u = units.get(x.visitId());
            if (u.merge(x.unitId(), -1, Integer::sum) == 0) u.remove(x.unitId());
            if (u.isEmpty()) units.remove(x.visitId());
        }
    }

    private final TrackedMap<Stage1State.Snapshot> byKey;
    private final TreeMap<String, Device> devices = new TreeMap<>();

    /** {@code byKey}: the stored snapshots (empty), bucketed into the state's segments. */
    Snapshots(TrackedMap<Stage1State.Snapshot> byKey) { if (!byKey.isEmpty()) throw new IllegalArgumentException("not empty"); this.byKey = byKey; }

    Stage1State.Snapshot get(String key) { return byKey.get(key); }
    boolean containsKey(String key) { return byKey.containsKey(key); }
    Collection<Stage1State.Snapshot> values() { return byKey.values(); }
    void forEach(BiConsumer<String, Stage1State.Snapshot> f) { byKey.forEach(f); }
    int size() { return byKey.size(); }
    boolean isEmpty() { return byKey.isEmpty(); }
    Set<String> segmentIds() { return byKey.segmentIds(); }
    SortedMap<String, Stage1State.Snapshot> entries(String segment) { return byKey.entries(segment); }

    void put(String key, Stage1State.Snapshot x) {
        Stage1State.Snapshot old = byKey.put(key, x);
        if (old != null) unindex(key, old);
        if (x.valid()) devices.computeIfAbsent(x.device(), d -> new Device()).add(new Pos(x.sourceTs(), key), x);
    }

    void removeIf(Predicate<Stage1State.Snapshot> p) { removeIf(p, Set.of()); }

    /** Removes the snapshots the predicate holds for, except those of {@code keep}, and returns them. Snapshots that contradict each other leave together:
     *  one left alone would count. */
    List<Stage1State.Snapshot> removeIf(Predicate<Stage1State.Snapshot> p, Set<String> keep) {
        List<Stage1State.Snapshot> gone = new ArrayList<>();
        Set<String> held = new HashSet<>();
        for (Device d : devices.values()) for (TreeMap<String, Stage1State.Snapshot> g : d.at.values())
            if (g.size() > 1 && !Device.agree(g.values()) && g.entrySet().stream().anyMatch(e -> keep.contains(e.getKey()) || !p.test(e.getValue())))
                held.addAll(g.keySet());
        byKey.removeIf((key, x) -> {
            if (keep.contains(key) || held.contains(key) || !p.test(x)) return false;
            unindex(key, x);
            return gone.add(x);
        });
        return gone;
    }

    private void unindex(String key, Stage1State.Snapshot x) {
        if (!x.valid()) return;
        Device d = devices.get(x.device());
        d.remove(new Pos(x.sourceTs(), key), x);
        if (d.at.isEmpty()) devices.remove(x.device());
    }

    /** The index of the valid snapshots that nothing contradicts, by equipment path. */
    SortedMap<String, Device> devices() { return Collections.unmodifiableSortedMap(devices); }
}
