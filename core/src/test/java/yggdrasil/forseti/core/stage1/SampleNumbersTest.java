package yggdrasil.forseti.core.stage1;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.core.stage1.Driver.*;
import static yggdrasil.forseti.core.stage1.Fixtures.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.journal.Row;
import yggdrasil.forseti.core.segment.TrackedMap;
import yggdrasil.forseti.core.stage1.Coverage.Interval;

/** Rule sheet S12 (the sample numbers of Q-wire v2) and P4 (the witnessed start); the twin of the oracle's test_sample_numbers. */
class SampleNumbersTest {
    static final String U1 = "UNIT0000000000001", OCC = InputParser.OCCUPANCY, MSG = InputParser.MESSAGES;
    static final long L = 720_000, H = 86_400_000, OUT = T + 20_000, BACK = T + 40_000, END = T + 60_000;

    /** One visit [T, END) of station1 under a numbered edge; every poll is one number of each device's stream. */
    static final class Run {
        final boolean plc;
        final Driver d;
        long birth = BIRTH, seq = 1;
        int bd;
        boolean numbered = true;
        Run(boolean plc) {
            this.plc = plc;
            d = new Driver(plc ? Fixtures.plc() : Fixtures.line2(), S1);
            d.roundTrip = true;
            d.shadow = null;   // the segment store is checked in numbersNoOpenVisitNeedsAreDropped
            if (!plc) { d.input(OCC, arrival("A", T, U1, S1)); d.input(OCC, departure("Ad", END, U1, S1, "A")); }
        }
        Run poll(long t) { return poll(t, "s1", (t - T) / 1000 + 100, t, true); }
        Run poll(long t, String stream, long number, Long ts, boolean running) {
            seq++;
            for (String dev : plc ? List.of(S1, NR1) : List.of(S1, NR1, NR2)) {
                List<ObjectNode> ms = new ArrayList<>();
                if (!dev.equals(S1)) ms.add(member("Torque", new DoubleNode(dev.equals(NR1) ? 20.5 : 0.0), 0, ts));
                ms.add(member("Running", BooleanNode.valueOf(dev.equals(S1) ? running : dev.equals(NR1)), 0, ts));
                if (plc) {
                    ms.add(member("UnitId", TextNode.valueOf(U1), 0, ts));
                    ms.add(member("VisitId", TextNode.valueOf(t >= T ? "V1" : "V0"), 0, ts));
                    ms.add(member("VisitPresent", BooleanNode.valueOf(T <= t && t < END), 0, ts));
                }
                ObjectNode m = d.message(dev, t, ms.toArray(new ObjectNode[0]));
                Json.putSafe(Json.putSafe(m, "birthPublishTs", birth), "publishTs", birth + seq).put("bdSeq", bd);
                Json.putSafe(m, "seq", seq % 256);
                if (numbered) Json.putSafe(m.put("sampleStream", stream), "sampleSeq", number);
                d.input(MSG, m);
            }
            return this;
        }
        Run polls(long lo, long hi) { for (long t = lo; t < hi; t += 1000) poll(t); return this; }
        void session(String kind, long at, ObjectNode payload) {
            for (String dev : List.of(S1, NR1, NR2)) {
                ObjectNode n = Driver.session(dev, kind, at, payload.deepCopy());
                Json.putSafe(n, "birthPublishTs", birth).put("bdSeq", bd);
                d.input(InputParser.SESSIONS, n);
            }
        }
        Run outage() {
            session("session-down", seq, Json.putSafe(Json.object(), "from", OUT - 1000).putNull("to"));
            birth = BACK; bd++; seq = 1;
            session("session-up", 1, Json.putSafe(Json.object(), "at", BACK).put("rebirth", false));
            return this;
        }
        JsonNode work() {
            ObjectNode ref = plc ? Stage1PlcStampedTest.ref("V1") : Json.object().put("mode", "occupancy-join").put("source", SOURCE).put("arrivalEventId", "A");
            List<Row> l = d.rows(Stage1.WORK_RECORDS, ref);
            return l.get(l.size() - 1).body();
        }
        JsonNode result() { d.cut(END + L); return work(); }
    }
    static Run withOutage(boolean plc, Consumer<Run> replay) {
        Run r = new Run(plc).polls(T - 5000, OUT).outage().polls(BACK, END + 5000);
        replay.accept(r);
        return r;
    }
    static List<String> reasons(JsonNode w) { List<String> l = new ArrayList<>(); w.get("insufficiencyReasons").forEach(x -> l.add(x.asText())); return l; }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aReplayedOutageLeavesTheVerdictOfNoOutage(boolean plc) {
        JsonNode expected = new Run(plc).polls(T - 5000, END + 5000).result();
        assertEquals("complete", expected.get("status").asText());
        JsonNode got = withOutage(plc, r -> r.polls(OUT, BACK)).result();
        assertEquals("complete", got.get("status").asText(), reasons(got).toString());
        assertEquals(expected.get("coverage"), got.get("coverage"));
        assertEquals(expected.get("members"), got.get("members"));
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aSampleMissingFromTheReplayStaysAGap(boolean plc) {
        JsonNode w = withOutage(plc, r -> r.polls(OUT, OUT + 7000).polls(OUT + 8000, BACK)).result();
        assertEquals("insufficient", w.get("status").asText());
        assertTrue(reasons(w).contains("session-gap"));
    }

    @Test void withoutNumbersAReplayProvesNothing() {
        Run r = new Run(false);
        r.numbered = false;
        assertTrue(reasons(r.polls(T - 5000, OUT).outage().polls(BACK, END + 5000).polls(OUT, BACK).result()).contains("session-gap"));
        assertTrue(r.d.state.numbers.isEmpty(), "a v1 wire keeps no numbers");
    }

    @Test void aNumberWithTwoTimesOrOnlyConflictsProvesNothing() {
        assertTrue(reasons(withOutage(false, r -> r.polls(OUT, BACK).poll(OUT + 5500, "s1", 125, OUT + 5500, true)).result()).contains("session-gap"));
        assertTrue(reasons(withOutage(false, r -> r.polls(OUT, BACK).poll(OUT + 5000, "s1", 125, OUT + 5000, false)).result()).contains("session-gap"));
    }

    @Test void aMessageWithoutASourceTimeStillDeliversItsNumber() {
        Run r = withOutage(false, x -> x.polls(OUT, OUT + 7000).poll(OUT + 7000, "s1", 127, null, true).polls(OUT + 8000, BACK));
        assertFalse(reasons(r.result()).contains("session-gap"));
        assertEquals(3, r.d.rejections.size(), "it is still refused at the door");
    }

    @Test void theLateNumberCompletesTheVerdictInALaterCut() {
        Run r = withOutage(false, x -> x.polls(OUT, BACK - 1000));
        r.d.cut(END + 5000);
        assertTrue(reasons(r.work()).contains("session-gap"));
        assertEquals("complete", r.poll(BACK - 1000).result().get("status").asText());
    }

    @Test void theProofOfOneDevice() {
        Set<String> changed = new HashSet<>();
        SampleNumbers n = numbers(changed);
        Object[][] claims = {{"a", 1, 1000}, {"a", 3, 3000}, {"a", 5, 5000}, {"b", 1, 9000}, {"a", 6, 6000}};
        for (Object[] c : claims) n.sample("d", (String) c[0], (int) c[1], (int) c[2], "m" + c[0] + c[1], "S", "x", (int) c[2]);
        n.untimed("d", "a", 2, 2000, "u", "U");
        n.sample("d", "a", 6, 6000, "other", "S", "x", 6500);
        SampleNumbers.Evidence e = n.of("d", 1, 1000);
        assertEquals(List.of(new Interval(1000, 3001)), e.delivered());
        assertEquals(List.of(new Interval(3001, 5000), new Interval(5001, 9000)), e.lost());
        assertTrue(e.unbroken("a", 1, "a", 3));
        assertFalse(e.unbroken("a", 3, "a", 5));
        assertFalse(e.unbroken("a", 1, "b", 1));
        n.withdraw("d", "a", 6, "other", "x");
        assertEquals(List.of(new Interval(1000, 3001), new Interval(5000, 6001)), n.of("d", 1, 1000).delivered(), "the refuted claim is withdrawn");
        changed.add("U");
        n.sessionsChanged();
        assertEquals(List.of(new Interval(5000, 6001)), n.of("d", 1, 1000).delivered(), "a definition-changed session proves nothing");
        changed.clear();
        n.sessionsChanged();
        n.sample("d", "a", 60, 5000, "ma5", "S", "x", 5000);
        assertFalse(n.of("d", 1, 1000).streams().get("a").containsKey(5L), "a message that came with two numbers proves neither");
    }
    @Test void aSourceTimeThatJumpsIsNotProved() {
        SampleNumbers n = numbers(Set.of());
        for (long[] c : new long[][]{{1, 0}, {2, 60_000}, {3, 61_000}, {4, 63_000}, {5, 65_001}}) n.sample("d", "a", c[0], c[1], "m" + c[0], "S", "x", c[1]);
        SampleNumbers.Evidence e = n.of("d", 1, 1000);
        assertEquals(List.of(new Interval(60_000, 63_001)), e.delivered());
        assertEquals(List.of(), e.lost());
    }
    private static SampleNumbers numbers(Set<String> changed) {
        return new SampleNumbers(TrackedMap.bucketed((k, x) -> "numbers/x", new yggdrasil.forseti.core.segment.Segments.Dirty()), () -> changed);
    }

    /** The equipment repeats V0 until just before V1: V0's expiry must not take V1's witness with it. */
    @Test void anExpiredVisitLeavesTheWitnessOfTheNextStart() {
        Run r = new Run(true);
        r.numbered = false;
        long early = T - H - L - 45_000;
        r.poll(early - 1000, "s1", 0, early - 1000, false).polls(T - 5000, T);
        r.d.cut(T - 1);
        r.polls(T, END + 5000);
        assertFalse(reasons(r.result()).contains("unwitnessed-visit-start"));
    }

    @Test void aDefinitionChangeTakesTheNumbersOfItsSessionBackWhicheverCameFirst() {
        for (boolean sameCut : new boolean[]{true, false}) {
            Run r = withOutage(false, x -> x.polls(OUT, OUT + 7000).polls(OUT + 8000, BACK));   // 127 is missing
            r.d.roundTrip = false;   // the same state object goes on: what was derived before the event must not be read after it
            r.birth = BACK + 500; r.bd++; r.seq = 1;
            r.poll(OUT + 7000, "s1", 127, null, true);   // it came without a time, in a session of its own
            if (!sameCut) { r.d.cut(END + 5000); assertFalse(reasons(r.work()).contains("session-gap")); }
            r.session("definition-changed", 1, Json.object().put("definitionSha256", "0".repeat(64)));
            assertTrue(reasons(r.result()).contains("session-gap"), "same cut " + sameCut);
        }
    }

    @Test void aMessageThatCameWithTwoNumbersProvesNeither() {
        Run r = withOutage(false, x -> x.polls(OUT, BACK));
        r.seq--;   // the last message again, under another number
        r.poll(BACK - 1000, "s1", 900, BACK - 1000, true);
        assertTrue(reasons(r.result()).contains("session-gap"));
    }

    /** Dropping numbers never changes what is proved from the bound on, also not for what arrives later. */
    @Test void droppingNumbersKeepsTheProofFromTheBoundOn() {
        int dropped = 0;
        for (int seed = 0; seed < 20_000; seed++) {
            Random r = new Random(seed);
            SampleNumbers all = numbers(Set.of()), pruned = numbers(Set.of());
            List<Consumer<SampleNumbers>> now = new ArrayList<>(), later = new ArrayList<>();
            long t = 0, from = 1000L * r.nextInt(60);
            int id = 0;
            for (int s = 0, streams = 1 + r.nextInt(3); s < streams; s++) {
                String stream = "s" + (char) ('a' + r.nextInt(3)) + s;
                for (int q = 0, n = 1 + r.nextInt(20); q < n; q++) {
                    t += r.nextInt(12) == 0 ? 9000 : 1000;
                    if (r.nextInt(8) == 0) continue;
                    final long seq = q, ts = t;
                    final String m = "m" + id++;
                    boolean untimed = r.nextInt(10) == 0, twice = r.nextInt(10) == 0;
                    (ts >= from && r.nextInt(4) == 0 ? later : now).add(x -> {
                        if (untimed) x.untimed("d", stream, seq, ts, m, "S"); else x.sample("d", stream, seq, ts, m, "S", "x", ts);
                        if (twice) x.sample("d", stream, seq, ts, m + "'", "S", "x", ts + 100);
                    });
                }
                t += 1000L * r.nextInt(5);
            }
            for (Consumer<SampleNumbers> c : now) { c.accept(all); c.accept(pruned); }
            pruned.prune(from, 1, 1000);
            dropped += all.size() - pruned.size();
            assertEquals(from(all, from), from(pruned, from), "seed " + seed);
            for (Consumer<SampleNumbers> c : later) { c.accept(all); c.accept(pruned); }
            assertEquals(from(all, from), from(pruned, from), "seed " + seed + ", after the late ones");
        }
        assertTrue(dropped > 100_000, dropped + " dropped");
    }
    private static List<List<Interval>> from(SampleNumbers n, long from) {
        SampleNumbers.Evidence e = n.of("d", 1, 1000);
        List<List<Interval>> out = new ArrayList<>();
        for (List<Interval> l : List.of(e.delivered(), e.lost())) {
            List<Interval> cut = new ArrayList<>();
            for (Interval x : l) if (x.end() > from) cut.add(new Interval(Math.max(from, x.start()), x.end()));
            out.add(cut);
        }
        return out;
    }

    @Test void numbersNoOpenVisitNeedsAreDropped() {
        Run r = new Run(false);
        r.d.shadow = shadow();
        r.d.shadowEveryStep = false;
        r.polls(T - 5000, END + 5000).result();
        int before = r.d.state.numbers.size();
        assertEquals(3 * 70, before);
        r.d.cut(END + 5000 + 45_000 + H + L + 10_000);
        assertEquals(3, r.d.state.numbers.size(), "the latest number of each device stays: it bounds what a new stream lost");
    }

    // --- P4 ---

    @Test void aVisitAlreadyPresentAtTheFirstObservationIsUnwitnessed() {
        Run r = new Run(true);
        r.numbered = false;
        assertEquals(List.of("unwitnessed-visit-start"), reasons(r.polls(T, END + 5000).result()));
    }

    @Test void theWitnessIsAtMostTheToleratedSilenceOld() {
        for (long before : new long[]{1000, 4000, 4001}) {
            Run r = new Run(true);
            r.numbered = false;
            assertEquals(before > 4000, reasons(r.poll(T - before).polls(T, END + 5000).result()).contains("unwitnessed-visit-start"), before + " ms");
        }
    }

    @Test void aNumberMissingBetweenTheWitnessAndTheStartUnwitnessesIt() {
        assertTrue(reasons(new Run(true).poll(T - 1000, "s1", 98, T - 1000, true).polls(T, END + 5000).result()).contains("unwitnessed-visit-start"));
    }

    @Test void aStartInsideAnOutageIsWitnessedOnceTheReplayShowsIt() {
        Run r = new Run(true).polls(T - 10_000, T - 5000).polls(T + 5000, END + 5000);
        r.d.cut(END);
        assertTrue(reasons(r.work()).contains("unwitnessed-visit-start"));
        JsonNode w = r.polls(T - 5000, T + 5000).result();
        assertFalse(reasons(w).contains("unwitnessed-visit-start"));
        assertEquals(T, w.get("interval").get("enter").longValue());
    }
}
