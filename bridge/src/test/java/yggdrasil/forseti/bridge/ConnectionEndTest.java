package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.QWireSessionTest.*;
import static yggdrasil.forseti.bridge.SessionStoreTest.covered;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The NBIRTH of another connection ends the one before it: the same end whether that connection's NDEATH came first, comes later or never. */
class ConnectionEndTest {
    static List<JsonNode> records(List<Emitted> l) {
        return l.stream().filter(Emitted.SessionEvent.class::isInstance).map(e -> SessionStoreTest.json(Records.encode(e, SessionStoreTest.TOPICS))).toList();
    }
    static List<Emitted> run(List<Frame> l) { return feed(new BridgeCore(Map.of()), l); }
    /** The same frames with the death of the first connection before the next NBIRTH, {@code after} frames behind it, and not at all. */
    static List<List<Frame>> places(List<Frame> first, Frame death, List<Frame> next, int after) {
        List<Frame> late = new ArrayList<>(next);
        late.add(Math.min(next.size(), after), death);
        return List.of(cat(first, f(death), next), cat(first, late), cat(first, next));
    }

    @Test
    void theEndIsTheSameWhereverTheDeathIs() {
        List<Object> end = List.of(down(D, B1, 3, B1 + 3000));
        for (List<Frame> l : places(session(0, B1, 3), ndeath(E, 0, B1 - 20), session(1, B2, 3), 2)) assertEquals(end, downs(run(l)));
    }

    @Test
    void aDeviceThatADeathEndedIsNotEndedAgain() {
        List<Emitted> out = run(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000), ddeath(D, 3, B1 + 2000), ddata(E, D2, 4, B1 + 3000), nbirth(E, 1, B2)));
        assertEquals(List.of(down(D, B1, 3, B1 + 2000), down(D2, B1, 4, B1 + 3000)), downs(out));
    }

    /** Muninn's clock went back 30 s over the restart: an end moved to the new birth would close there and leave the lost time open. */
    @Test
    void theEndIsNotMovedToABirthBeforeIt() {
        List<Frame> second = f(nbirth(E, 1, B1 + 31_000), dbirth(E, D, 1, B1 + 31_000), ddata(E, D, 2, B1 + 63_000));
        for (List<Frame> l : places(session(0, B1, 60), ndeath(E, 0, B1 - 20), second, 2)) {
            List<Emitted> out = run(l);
            assertEquals(down(D, B1, 60, B1 + 60_000), downs(out).get(0));
            List<JsonNode> e = records(out);
            assertTrue(covered(e, D, B1 + 61_000), "a sample lost at the restart");
            assertFalse(covered(List.of(e.get(0), e.get(1)), D, B1 + 59_000), "a sample that was received");
        }
    }

    /** An NBIRTH without a number that an NBIRTH before it has overtaken, or a clock that went back before the first birth. */
    @Test
    void aBirthBeforeTheFirstOneDoesNotPutTheReceivedSamplesOutside() {
        List<JsonNode> e = records(run(cat(session(0, B1, 60), f(nbirth(E, 1, B1 - 100), dbirth(E, D, 1, B1 - 50)))));
        assertFalse(covered(e, D, B1 + 30_000));
        assertTrue(covered(e, D, B1 + 60_500));
    }

    /** A late DDEATH can be the only sign of a loss that the end does not cover, because the next birth closed that end before it. */
    @Test
    void aLateDeathOfADeviceStillShowsWhatWasLostBeforeIt() {
        List<Frame> l = f(born(nbirth(E, 1, B1), 7), born(dbirth(E, D, 1, B1), 7), born(ddata(E, D, 2, B1 + 20), 7),   // seq 3 is lost
            born(nbirth(E, 2, B1 + 30), 8), born(dbirth(E, D, 1, B1 + 30), 8), born(ddeath(D, 4, B1 + 60), 7), born(ddeath(D, 4, B1 + 60), 7));
        List<Emitted> out = run(l);
        assertEquals(List.of(List.of(D, B1, 4L, B1 + 20, B1 + 60, 1L)), gaps(out), "once");
        assertEquals(List.of(down(D, B1, 2, B1 + 20), down(D, B1, 4, B1 + 60)), downs(out));
        assertEquals(List.of("repeat-death"), reasons(out), "the second of the two");
        for (long t : new long[]{40, 61, 5_000}) assertTrue(covered(records(out), D, B1 + t), "" + t);
    }

    /** Nothing closes the end of the death but a birth after it, though the end before it is closed: by a birth of a clock that went back,
     *  or by the session before, which was born in the same millisecond. */
    @Test
    void aLateDeathOfADeviceEndsItWhenTheEndBeforeIsClosed() {
        for (long[] x : new long[][]{{3, 60}, {2, 60}, {2, 15}, {2, 20}}) {   // also with the seq of the end before: later, earlier and the same
            List<Emitted> out = run(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 10), 7), born(ddata(E, D, 2, B1 + 20), 7),
                born(nbirth(E, 1, B1 + 30), 8), born(dbirth(E, D, 1, B1 + 30), 8), born(ddeath(D, x[0], B1 + x[1]), 7)));
            assertEquals(List.of(down(D, B1, 2, B1 + 20), down(D, B1, x[0], B1 + x[1])), downs(out));
            if (x[1] == 60) assertTrue(covered(records(out), D, B1 + 61), out.toString());
        }
        List<JsonNode> twin = records(run(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1), 7), born(nbirth(E, 1, B1), 8), born(dbirth(E, D, 1, B1), 8),
            born(nbirth(E, 2, B1 + 200), 9), born(dbirth(E, D, 1, B1 + 200), 9), born(ddeath(D, 2, B1 + 50), 8))));
        assertTrue(covered(twin, D, B1 + 60), twin.toString());
        assertFalse(covered(twin, D, B1 + 200), twin.toString());
    }

    /** D2 did not come back under the latest birth: it ends in its own, once, and D in the latest. */
    @Test
    void aDeviceOfAnEarlierBirthEndsInItsOwnBirth() {
        long b3 = B2 + 60_000;
        List<Emitted> out = run(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1500), ncmdRebirth(E, B2), nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000), nbirth(E, 1, b3)));
        assertEquals(List.of(down(D2, B1, 2, B1 + 1500), down(D, B2, 1, B2 + 1000)), downs(out));
    }

    /** While a missing NBIRTH is signalled the connection ends as session-ambiguous, which covers the time already: no second record. */
    @Test
    void aConnectionWithASignalledMissingBirthEndsAsAmbiguousOnly() {
        List<Emitted> out = run(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), ddata(E, D, 2, B1 + 2000), ddata(E, D, 0, B1 + 3000), nbirth(E, 1, B2)));
        assertEquals(List.of(), downs(out));
        List<JsonNode> e = records(out);
        assertEquals(1, e.stream().filter(x -> x.get("kind").textValue().equals("session-ambiguous")).count(), e.toString());
        assertTrue(covered(e, D, B1 + 2500));
    }

    /** The store has the end before Kafka does: a bridge that dies in between writes it at the next start. */
    @Test
    void theEndIsWrittenAgainAfterACrash(@TempDir Path dir) throws Exception {
        SessionStoreTest.Kafka k = new SessionStoreTest.Kafka();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) {
            l.accept(session(0, B1, 2));
            k.flush();
            l.accept(f(nbirth(E, 1, B2)));
        }
        assertEquals(0, k.events().stream().filter(e -> e.get("kind").textValue().equals("session-down")).count(), "not acknowledged");
        k.flying.clear();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) { l.accept(session(2, B2 + 9000, 2)); }
        k.flush();
        List<JsonNode> has = k.events();
        assertTrue(has.stream().anyMatch(e -> e.get("kind").textValue().equals("session-down") && e.get("birthPublishTs").longValue() == B1 && e.get("payload").get("from").longValue() == B1 + 2000), has.toString());
        assertTrue(covered(has, D, B1 + 2500));
        assertFalse(covered(has, D, B2 + 10_000));
    }

    /** The end of a session born in the millisecond of the one before closes where it starts. Until the device is born again, a restart
     *  writes it from the next millisecond, also when the file was written for that end. */
    @Test
    void aCrashBeforeTheDeviceIsBornAgainKeepsTheEndOfATwinOpen(@TempDir Path dir) throws Exception {
        SessionStoreTest.Kafka k = new SessionStoreTest.Kafka();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) {
            for (int s = 0; s < 2; s++) l.accept(f(nbirth(E, s, B1), device("DBIRTH", E, D, 1, B1, scan(B1))));
            k.flush();
            l.accept(f(nbirth(E, 2, B1 + 500)));
        }
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) { l.accept(f(nbirth(E, 3, B1 + 5000), device("DBIRTH", E, D, 1, B1 + 5000, scan(B1 + 5000)))); }
        k.flush();
        assertTrue(covered(k.events(), D, B1 + 100), k.events().toString());
        assertFalse(covered(k.events(), D, B1 + 5000), k.events().toString());
    }

    /** The end that the next NBIRTH wrote is sent again from its own record: the store does not hold the session for it. */
    @Test
    void theStoreLetsTheSessionGoThoughItsEndIsNotAcknowledged(@TempDir Path dir) throws Exception {
        SessionStoreTest.Kafka k = new SessionStoreTest.Kafka();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) {
            l.accept(session(0, B1, 2));
            k.flush();
            l.pipeline.tick(B1 + 10_000);
            l.pipeline.tick(B1 + 20_000);
            l.accept(f(ddata(E, D, 3, B1 + 3000)));
            l.pipeline.tick(B1 + 30_000);   // waits for that DDATA
            l.accept(f(nbirth(E, 1, B2)));
            k.acknowledge(0);
            l.pipeline.tick(B1 + 30_001);
            assertEquals(0, l.file.read().get("sessions").size());
            assertEquals(1, l.file.read().get("waiting").size());
        }
        k.flying.clear();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) { }
        assertTrue(covered(k.events(), D, B1 + 3500), k.events().toString());
    }

    /** The file says the same of the sessions, gaps and births as without the ends that an NBIRTH wrote, whenever those are acknowledged:
     *  a crash leaves what it left before, and those ends beside it. So does a stop, and the next start writes the same and those. */
    @Test
    void theEndChangesNothingElseInTheStore(@TempDir Path root) throws Exception {
        int ends = 0, apart = 0, again = 0;
        for (int seed = 0; seed < 150; seed++) {
            Random r = new Random(seed);
            List<Sent> l = delivered(history(r), r);
            try (SessionStoreFile fa = new SessionStoreFile(root.resolve("a" + seed), SessionStoreTest.ID); SessionStoreFile fb = new SessionStoreFile(root.resolve("b" + seed), SessionStoreTest.ID)) {
                Set<String> had = new HashSet<>();   // every end that an NBIRTH wrote
                List<String> left = List.of();   // the ends that were not acknowledged when the last life ended
                for (int life = 0; life < 3; life++) {
                    BridgeCore core = new BridgeCore(Map.of());
                    SessionStore a = new SessionStore(fa, SessionStoreTest.TOPICS), b = new SessionStore(fb, SessionStoreTest.TOPICS);
                    SessionStoreTest.Kafka ka = new SessionStoreTest.Kafka(), kb = new SessionStoreTest.Kafka();
                    a.recover(ka, new RunRecord(), null);
                    b.recover(kb, new RunRecord(), null);
                    List<String> more = new ArrayList<>();
                    for (Records.Out o : ka.has) more.add(value(o));
                    for (Records.Out o : kb.has) assertTrue(more.remove(value(o)), "seed " + seed + ": " + value(o));
                    for (String o : left) assertTrue(more.remove(o), "seed " + seed + ": " + o);
                    assertTrue(had.containsAll(more), "seed " + seed + ": " + more);
                    again += left.size();
                    List<Runnable> both = new ArrayList<>();
                    List<Map.Entry<String, Runnable>> own = new ArrayList<>();
                    for (Sent s : l.subList(Math.min(25 * life, l.size()), Math.min(25 * life + 25, l.size()))) {
                        List<Emitted> out = s.frame() == null ? core.connectionLost() : core.accept(s.frame()), rest = new ArrayList<>(out);
                        rest.removeIf(core::endedByNextBirth);
                        ends += out.size() - rest.size();
                        a.before(core.edges(), out, core);
                        b.before(core.edges(), rest, core);
                        for (Emitted e : out) {
                            Runnable x = a.sending(e);
                            if (core.endedByNextBirth(e)) {
                                own.add(Map.entry(value(Records.encode(e, SessionStoreTest.TOPICS)), x));
                                had.add(own.get(own.size() - 1).getKey());
                                continue;
                            }
                            Runnable y = b.sending(e);
                            both.add(() -> { x.run(); y.run(); });
                        }
                        while (!both.isEmpty() && r.nextInt(3) > 0) both.remove(r.nextInt(both.size())).run();
                        if (!own.isEmpty() && r.nextInt(8) == 0) own.remove(r.nextInt(own.size())).getValue().run();
                        a.tick(s.at() * 20, core);
                        b.tick(s.at() * 20, core);
                        if (same(fa.read(), fb.read(), own, had, "seed " + seed) > 0) apart++;
                    }
                    if (r.nextBoolean()) {
                        both.forEach(Runnable::run);
                        a.stop(core);
                        b.stop(core);
                        same(fa.read(), fb.read(), own, had, "seed " + seed + " stopped");
                    }
                    left = own.stream().map(Map.Entry::getKey).toList();
                }
            }
        }
        assertTrue(ends > 50 && apart > 200 && again > 20, ends + " ends, " + apart + " times one waited, " + again + " written again");
    }

    private static String value(Records.Out o) { return new String(o.value(), java.nio.charset.StandardCharsets.UTF_8); }

    /** How many events wait in {@code x} and not in {@code y}; each of {@code own} is one of them, the others are of {@code had}, and nothing else differs. */
    private static int same(JsonNode x, JsonNode y, List<Map.Entry<String, Runnable>> own, Set<String> had, String where) {
        for (String k : List.of("sessions", "gaps", "born")) assertEquals(y.get(k), x.get(k), where + ": " + k);
        List<String> more = new ArrayList<>();
        for (JsonNode w : x.get("waiting")) more.add(w.get("value").textValue());
        for (JsonNode w : y.get("waiting")) assertTrue(more.remove(w.get("value").textValue()), where + ": " + w);
        int n = more.size();
        for (Map.Entry<String, Runnable> o : own) assertTrue(more.remove(o.getKey()), where + ": not in the file: " + o.getKey());
        assertTrue(had.containsAll(more), where + ": " + more);
        return n;
    }

    /** A session that a lost broker ended is not held open by the NBIRTH of a later connection. */
    @Test
    void aTwinThatHadEndedBeforeTheNextConnectionStillClosesAtItsMillisecond(@TempDir Path dir) throws Exception {
        SessionStoreTest.Kafka k = new SessionStoreTest.Kafka();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, k).start()) {
            for (int s = 1; s < 3; s++) l.accept(f(nbirth(E, s, B1), device("DBIRTH", E, D, 1, B1, scan(B1)), Frame.connectionLost(B1)));
            l.accept(f(nbirth(E, 3, B1), device("DBIRTH", E, D2, 1, B1, scan(B1))));
        }
        SessionStoreTest.Kafka again = new SessionStoreTest.Kafka();
        try (SessionStoreTest.Life l = new SessionStoreTest.Life(dir, again).start()) { }
        assertTrue(again.events().stream().noneMatch(e -> e.get("device").textValue().equals(D) && e.get("kind").textValue().equals("session-down") && e.get("payload").get("from").longValue() > B1), again.events().toString());
    }

    @Test
    void aThirdConnectionEndsOnlyTheSecond() {
        long b3 = B2 + 600_000;
        for (long bdSeq : new long[]{0, 2}) {
            List<Emitted> out = run(cat(session(0, B1, 2), session(1, B2, 3), session(bdSeq, b3, 2)));
            assertEquals(List.of(down(D, B1, 2, B1 + 2000), down(D, B2, 3, B2 + 3000)), downs(out));
        }
        // the deaths that come after all are still each of its own connection, the latest first
        List<Emitted> late = run(cat(session(0, B1, 2), session(1, B2, 3), session(2, b3, 2), f(ndeath(E, 1, B2 + 9000), ndeath(E, 0, B1 + 9000))));
        assertEquals(List.of(ev("stale-death", D, B2, 1, 3L), ev("stale-death", D, B1, 0, 2L)), QWireSessionTest.events(late).stream().filter(x -> x.startsWith("stale")).toList());
        assertEquals(2, downs(late).size());
    }

    @Test
    void theDeathOfADeviceBeforeTheDeathOfItsConnectionLeavesNothingToName() {
        List<Emitted> out = run(cat(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(nbirth(E, 1, B2), 8), born(ddeath(D, 2, B1 + 2000), 7)), f(ndeath(E, 0, B1 + 9000))));
        assertEquals(List.of(down(D, B1, 1, B1 + 1000), down(D, B1, 2, B1 + 2000)), downs(out));
        assertEquals(List.of("no-device"), reasons(out));
    }

    private static final long[] SKEWS = {0, 0, 40, -40, 5_000}, STEPS = {10, 10, 500, 0, -30, -400, -100_000};

    /** Two connections, one or two devices, losses, deaths of devices, late messages, clocks that differ or go back: the three places of the
     *  NDEATH give the same ends (beside them the end that a late DDEATH writes), and no time that is covered with the death first is uncovered with it late or missing. */
    @Test
    void randomHistoriesEndTheSameWhereverTheDeathIs() {
        int ended = 0, lost = 0, back = 0;
        for (int seed = 0; seed < 3_000; seed++) {
            Random r = new Random(seed);
            long skew = SKEWS[r.nextInt(SKEWS.length)], step = STEPS[r.nextInt(STEPS.length)], now = B1;
            boolean numbered = r.nextBoolean(), loses = r.nextBoolean();
            List<String> devices = r.nextInt(3) == 0 ? List.of(D, D2) : List.of(D);
            List<Frame> first = new ArrayList<>(), overtaken = new ArrayList<>(), next = new ArrayList<>();
            List<Map.Entry<String, Long>> missing = new ArrayList<>();
            Set<String> dead = new HashSet<>();
            first.add(number(nbirth(E, 0, now), numbered, 1));
            long seq = 1;
            for (String d : devices) { now += 1 + r.nextInt(20); first.add(number(device("DBIRTH", E, d, seq++, now, scan(now + skew)), numbered, 1)); }
            for (int i = r.nextInt(12); i > 0; i--) {
                String d = devices.get(r.nextInt(devices.size()));
                if (dead.contains(d)) continue;
                now += 1 + r.nextInt(60);
                boolean dies = r.nextInt(8) == 0;
                Frame x = number(dies ? ddeath(d, seq++, now) : device("DDATA", E, d, seq++, now, scan(now + skew)), numbered, 1);
                if (dies) dead.add(d);
                if (loses && r.nextInt(3) == 0) { if (!dies) missing.add(Map.entry(d, now + skew)); }
                else if (numbered && r.nextInt(5) == 0) overtaken.add(x);   // without a number such a message counts as one of the next birth
                else first.add(x);
            }
            long birth = now + step;
            Frame death = ndeath(E, 0, r.nextBoolean() ? B1 - 5 : Math.min(now, birth - 1) + 1);
            next.add(number(nbirth(E, 1, birth), numbered, 2));
            seq = 1;
            for (String d : devices) next.add(number(device("DBIRTH", E, d, seq++, birth + 1, scan(birth + 1 + skew)), numbered, 2));
            for (int i = r.nextInt(4); i > 0; i--) next.add(number(device("DDATA", E, D, seq++, birth + 50 * seq, scan(birth + 50 * seq + skew)), numbered, 2));
            for (Frame x : overtaken) next.add(1 + r.nextInt(next.size()), x);
            List<List<Frame>> places = places(first, death, next, 1 + r.nextInt(next.size()));
            List<List<Object>> ends = new ArrayList<>();
            List<List<JsonNode>> events = new ArrayList<>();
            for (List<Frame> l : places) {
                List<Emitted> out = run(l);
                ends.add(downs(out).stream().filter(x -> ((List<?>) x).get(1).equals(B1)).sorted(Comparator.comparing(Object::toString)).toList());
                events.add(records(out));
            }
            assertTrue(ends.get(1).containsAll(ends.get(0)), "seed " + seed + ": late, step " + step + ", skew " + skew);
            assertTrue(ends.get(2).containsAll(ends.get(0)), "seed " + seed + ": never, step " + step + ", skew " + skew);
            ended += ends.get(0).size();
            if (step < 0) back++;
            Set<Long> times = new HashSet<>();
            for (long t = B1 - 50; t <= Math.max(now, birth) + 400; t += 7) times.add(t);
            for (JsonNode e : events.get(0)) for (String x : List.of("from", "to")) if (e.get("payload").path(x).isNumber()) { times.add(e.get("payload").get(x).longValue()); times.add(e.get("payload").get(x).longValue() - 1); }
            for (String d : devices) for (long t : times) if (covered(events.get(0), d, t)) {
                assertTrue(covered(events.get(1), d, t), "seed " + seed + ": late: " + d + " " + (t - B1));
                assertTrue(covered(events.get(2), d, t), "seed " + seed + ": never: " + d + " " + (t - B1));
            }
            if (skew == 0 && step > 0) for (Map.Entry<String, Long> m : missing) for (List<JsonNode> e : events) {
                lost++;
                assertTrue(covered(e, m.getKey(), m.getValue()), "seed " + seed + ": lost unseen: " + m.getKey() + " " + (m.getValue() - B1));
            }
        }
        assertTrue(ended > 2_000 && lost > 500 && back > 900, ended + " ends, " + lost + " lost, " + back + " with a clock that went back");
    }

    private static Frame number(Frame f, boolean numbered, long n) { return numbered ? born(f, n) : f; }
}
