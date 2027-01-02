package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.QWireSessionTest.*;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What a person reads about refused data while the bridge runs, and that nothing else changes for it. */
class EdgeNoticesTest {
    /** A bridge with a clock the test sets; the frames keep their own receipt times. */
    private static final class Bridge {
        long now = 1_000;
        final List<String> lines = new ArrayList<>();
        final List<Emitted> records = new ArrayList<>();
        final RunRecord run = new RunRecord();
        final Pipeline pipeline;
        Bridge(InputStage... inputs) {
            pipeline = new Pipeline(new BridgeCore(Map.of()), List.of(inputs), List.of(), new StagesTest.ListSink(), Records.Topics.DEFAULT, run, null, null)
                .tell(new EdgeNotices(() -> now, lines::add));
        }
        Bridge take(List<Frame> l) { for (Frame f : l) pipeline.accept(f, f.receivedAt()); return this; }
        Bridge take(Frame... l) { return take(List.of(l)); }
        Bridge lost() { return take(Frame.connectionLost(0)); }
        /** Time passes with the queue empty, in the steps of the main loop. */
        Bridge pass(long ms) { for (long end = now + ms; now < end; ) { now = Math.min(end, now + 100); pipeline.tick(0); } return this; }
        /** The lines since the last call, in short: {@code no-birth open 3 +3}, {@code no-birth birth 3 +0}, {@code refused 2 / 5}. */
        List<String> said() {
            List<String> l = new ArrayList<>();
            for (String s : lines) {
                JsonNode n = json(s);
                if (s.startsWith("[BRIDGE] no-birth ")) l.add("no-birth " + (n.has("end") ? n.get("end").textValue() : "open") + " " + n.get("refused") + " +" + n.get("added"));
                else if (s.startsWith("[BRIDGE] refused ")) l.add("refused " + n.get("refused") + " / " + n.get("written"));
                else l.add(s);
            }
            lines.clear();
            return l;
        }
        JsonNode last() { return json(lines.get(lines.size() - 1)); }
    }
    static JsonNode json(String line) {
        try { return new ObjectMapper().readTree(line.substring(line.indexOf('{'))); } catch (Exception e) { throw new IllegalStateException(line, e); }
    }
    static Frame bad(Frame f) { return new Frame(f.topic(), new byte[]{1, 2, 3}, f.receivedAt()); }
    static Frame data(long seq) { return ddata(E, D, seq, B1 + 1000 * seq); }
    static Frame group(Frame f, String group) { return new Frame(f.topic().replace("/" + GROUP + "/", "/" + group + "/"), f.payload(), f.receivedAt()); }

    // --- the state ---

    @Test
    void anEdgeWithoutABirthIsToldAfterFifteenSecondsThenEveryFiveMinutesAndWhenItsBirthCame() {
        Bridge b = new Bridge().take(data(5)).pass(14_900);
        assertEquals(List.of(), b.said());
        b.take(data(6)).pass(100);   // a later refusal does not put the line off
        JsonNode n = b.last();
        assertEquals("line2", n.get("group").textValue());
        assertEquals(E, n.get("edge").textValue());
        assertEquals("{\"birthless\":{\"DDATA\":2}}", n.get("reasons").toString());
        assertEquals(data(5).receivedAt(), n.get("firstRefusedAt").longValue());
        assertEquals(data(6).receivedAt(), n.get("lastRefusedAt").longValue());
        assertEquals("[{\"device\":\"" + D + "\",\"refused\":2,\"written\":0}]", n.get("devices").toString());
        assertFalse(n.has("incomplete"));
        assertEquals(List.of("no-birth open 2 +2"), b.said());
        assertEquals(List.of(), b.pass(299_900).said());
        assertEquals(List.of("no-birth open 2 +0"), b.pass(100).said(), "it still has no birth");
        assertEquals(List.of("no-birth birth 3 +1"), b.take(data(7)).take(nbirth(E, 0, B2)).said());
        assertEquals(List.of(), b.pass(700_000).said());
    }

    @Test
    void aBirthThatComesInTimeLeavesOneLineOfWhatWasLostUntilThen() {
        assertEquals(List.of("no-birth birth 1 +1"), new Bridge().take(data(5)).pass(2_000).take(session(0, B1, 3)).pass(700_000).said());
        assertEquals(List.of(), new Bridge().take(dbirth(E, D, 1, B1)).pass(2_000).take(session(0, B1, 3)).pass(700_000).said(), "only its DBIRTH came first");
    }

    @Test
    void aDeathEndsTheStateAndIsNoBirth() {
        Bridge b = new Bridge().take(data(5)).pass(15_000);
        b.said();
        assertEquals(List.of("no-birth death 1 +0"), b.take(ndeath(E, 0, B1)).said());
        assertEquals(List.of("no-birth open 1 +1"), b.take(data(6)).pass(15_000).said(), "a new one, counted from the start");
    }

    @Test
    void aDeathThatEndsNothingIsNoEnd() {
        Bridge b = new Bridge().take(data(5)).pass(15_000);
        b.said();
        assertEquals(List.of(), b.take(bad(ndeath(E, 0, B1))).said());
    }

    @Test
    void aMissingBirthInsideAConnectionIsToldWithTheReasonsOfTheRecords() {
        // D2 was never up under birth 7, so its data is refused as of an earlier birth; the cause is the missing NBIRTH all the same.
        Bridge b = new Bridge().take(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1), 7), born(ddata(E, D, 2, B1 + 50), 9), born(ddata(E, D2, 3, B1 + 60), 7), born(ddata(E, D, 2, B1 + 40), 7)).pass(15_000);
        assertEquals("{\"earlier-birth\":{\"DDATA\":1},\"missing-birth\":{\"DDATA\":1}}", b.last().get("reasons").toString());
        assertEquals(1, b.last().get("written").longValue());
        assertEquals(List.of("no-birth open 2 +2"), b.said());
        assertEquals(List.of(), b.pass(200_000).said(), "each refusal is in one line only");
    }

    @Test
    void anEdgeWhoseBirthIsLostBeforeAnyDataIsToldToo() {
        assertEquals(List.of("no-birth open 1 +1"), new Bridge().take(dbirth(E, D, 1, B1)).pass(15_000).said());
    }

    @Test
    void aRefusedBirthIsNoBirthAndIsNamed() {
        Bridge b = new Bridge().take(data(5), bad(nbirth(E, 0, B1))).pass(15_000);
        assertEquals("{\"birthless\":{\"DDATA\":1},\"malformed\":{\"NBIRTH\":1}}", b.last().get("reasons").toString());
    }

    /** No data was refused and each state is short, but a person has to know that the births are refused. */
    @Test
    void shortStatesWithARefusedBirthAreNotSilent() {
        Bridge b = new Bridge().take(session(0, B1, 2));
        for (int i = 0; i < 3; i++) b.take(born(dbirth(E, D, 1, B2 + i), 9 + i), bad(nbirth(E, 1, B2 + i)), ndeath(E, 0, B2 + i)).pass(10_000);
        assertEquals(3, b.said().stream().filter(s -> s.startsWith("no-birth death")).count());
    }

    // --- silence after the bridge lost its connection ---

    @Test
    void afterALostConnectionASilentEdgeIsToldOnceFromTheFirstFrameOn() {
        Bridge b = new Bridge().take(session(0, B1, 3)).lost().pass(60_000);
        assertEquals(List.of(), b.said(), "the bridge may not be subscribed yet");
        b.take(new Frame("spBv1.0/STATE/host-1", "{}".getBytes(), 0)).pass(15_000);
        assertTrue(b.last().get("firstRefusedAt").isNull());
        assertEquals(List.of("no-birth open 0 +0"), b.said());
        assertEquals(List.of(), b.pass(700_000).said(), "once");
        assertEquals(List.of("no-birth open 1 +1"), b.take(data(9)).pass(15_000).said());
        assertEquals(List.of("no-birth birth 1 +0"), b.take(nbirth(E, 1, B2)).said());
    }

    @Test
    void aSecondLossStartsTheSilenceAgainAndKeepsACountThatRuns() {
        Frame other = nbirth("edge-other", 0, B1);
        Bridge b = new Bridge().take(session(0, B1, 3)).lost().take(other).pass(10_000).lost().pass(30_000);
        assertEquals(List.of(), b.said());
        assertEquals(List.of("no-birth open 0 +0"), b.take(nbirth("edge-other", 1, B2)).pass(15_000).said());

        b = new Bridge().take(data(5)).pass(12_000).lost().pass(3_000);
        assertEquals(List.of("no-birth open 1 +1"), b.said());
    }

    @Test
    void anEdgeThatIsBackInTimeIsNotToldSilent() {
        assertEquals(List.of(), new Bridge().take(session(0, B1, 3)).lost().take(session(1, B2, 3)).pass(700_000).said());
    }

    @Test
    void aRefusedBirthAfterALossIsNotLost() {
        assertEquals(List.of("no-birth open 1 +1"), new Bridge().take(session(0, B1, 3)).lost().take(bad(nbirth(E, 1, B2))).pass(15_000).said());
    }

    // --- the counts ---

    static List<Frame> five() { return f(born(nbirth(E, 0, B1), 5), born(dbirth(E, D, 1, B1), 5), born(dbirth(E, D2, 2, B1), 5)); }

    /** An edge whose number store went back: its births and all it sends are refused, and the core's session of before looks well. */
    @Test
    void anEdgeWhoseNumberWentBackIsToldBeforeItsFirstResultIsLost() {
        List<Frame> back = f(born(nbirth(E, 1, B2), 3), born(dbirth(E, D, 1, B2), 3));
        for (List<Frame> l : List.of(back, cat(back, f(ndeath(E, 0, B1 - 20))), cat(f(ndeath(E, 0, B1 - 20)), back))) {
            Bridge b = new Bridge().take(five()).take(l).pass(15_000);
            assertEquals("{\"earlier-birth\":{\"DBIRTH\":1,\"NBIRTH\":1}}", b.last().get("reasons").toString());
            assertEquals(List.of("refused 2 / 0"), b.said());
        }
    }

    @Test
    void aBirthThatIsOnlyRefusedIsToldWithoutAnythingElse() {
        assertEquals(List.of("refused 1 / 0"), new Bridge().take(five()).take(born(nbirth(E, 1, B2), 3)).pass(15_000).said());
        assertEquals(List.of("refused 1 / 0"), new Bridge().take(bad(nbirth(E, 1, B2))).pass(15_000).said(), "the core has not even met the edge");
    }

    /** One late message is one line with the count 1, and no line after it. */
    @Test
    void theCountsEndWhenNothingIsRefusedAnyMore() {
        Bridge b = new Bridge().take(five()).take(born(ddata(E, D, 9, B1 + 10), 2));
        for (int i = 3; i < 13; i++) b.take(born(ddata(E, D2, i, B1 + 100 * i), 5)).pass(1_000);
        assertEquals(List.of("refused 1 / 10"), b.pass(5_000).said());
        assertEquals(List.of(), b.pass(1_000_000).said());
    }

    /** What is written of other devices does not hide a device of which nothing is, nor does it stop the line. */
    @Test
    void aDeviceOfWhichEverythingIsRefusedShowsBesideOneThatIsWell() {
        Bridge b = new Bridge().take(five()).take(born(ddeath(D, 3, B1 + 100), 5));
        // less than half the range of seq after the DDEATH: what comes later the core takes for data from before it
        for (int i = 0; i < 64; i++) b.take(born(ddata(E, D, 4 + 2 * i, B1 + 5000 * i), 5), born(ddata(E, D2, 5 + 2 * i, B1 + 5000 * i), 5)).pass(5_000);
        JsonNode n = json(b.lines.get(0));
        assertEquals("{\"device-dead\":{\"DDATA\":3}}", n.get("reasons").toString());
        assertEquals("[{\"device\":\"" + D + "\",\"refused\":3,\"written\":0}]", n.get("devices").toString());
        assertEquals(3, n.get("written").longValue());
        assertEquals(List.of("refused 3 / 3", "refused 60 / 60"), b.said());
    }

    /** One late message of a device that is well: what was written of it since stands beside what was refused. */
    @Test
    void aNamedDeviceHasItsOwnWrittenCount() {
        Bridge b = new Bridge().take(five()).take(born(ddata(E, D, 9, B1 + 10), 2));
        b.take(born(ddata(E, D, 3, B1 + 100), 5), born(ddata(E, D2, 4, B1 + 200), 5), born(ddata(E, D, 5, B1 + 300), 5)).pass(15_000);
        assertEquals("[{\"device\":\"" + D + "\",\"refused\":1,\"written\":2}]", b.last().get("devices").toString());
        assertEquals(3, b.last().get("written").longValue());

        b = new Bridge().take(five()).take(born(ddata(E, D, 9, B1 + 10), 2));
        for (int i = 3; i < 12; i++) b.take(born(ddata(E, D2, i, B1 + 100 * i), 5));
        b.take(born(ddata(E, D2, 9, B1 + 20), 2)).pass(15_000);
        assertEquals("{\"device\":\"" + D2 + "\",\"refused\":1,\"written\":9}", b.last().get("devices").get(1).toString(), "also before its first refusal");
    }

    /** More devices than it counts: a number it does not know is null, not 0. */
    @Test
    void aWrittenCountThatIsNotKnownIsNotZero() {
        Bridge b = new Bridge().take(born(nbirth(E, 0, B1), 5));
        for (int i = 0; i < 52; i++) b.take(born(dbirth(E, "d" + i, 1 + i, B1), 5));
        b.take(born(ddata(E, "d0", 9, B1 + 10), 2));
        for (int i = 1; i < 52; i++) b.take(born(ddata(E, "d" + i, 52 + i, B1 + 100 + i), 5));
        b.take(born(ddata(E, "d51", 9, B1 + 20), 2), born(ddata(E, "d50", 9, B1 + 20), 2)).pass(15_000);
        List<String> l = new ArrayList<>();
        b.last().get("devices").forEach(x -> l.add(x.get("device").textValue() + " " + x.get("written")));
        assertEquals(List.of("d0 null", "d51 null", "d50 1"), l);
    }

    @Test
    void aRefusedBirthDoesNotWaitForTheFiveMinutesOfAnEarlierLine() {
        Bridge b = new Bridge().take(five()).take(born(dbirth(E, D, 1, B1), 2)).pass(16_000);
        assertEquals(List.of("refused 1 / 0"), b.said());
        b.take(born(nbirth(E, 1, B2), 3), born(dbirth(E, D, 1, B2), 3)).pass(15_000);
        assertEquals(List.of("refused 2 / 0"), b.said());
        for (int i = 0; i < 28; i++) b.take(born(nbirth(E, 1, B2 + i), 3)).pass(10_000);
        assertEquals(List.of(), b.said(), "the next ones do");
        assertEquals(List.of("refused 28 / 0"), b.pass(20_000).said());
    }

    /** An NBIRTH that opened a birth is no refused one, whatever went to the dead-letter with it. */
    @Test
    void aBirthThatIsTakenIsNoRefusedOne() {
        Bridge b = new Bridge().take(nbirth(E, 0, B1), nbirth(E, 0, B2));
        assertEquals(List.of(), b.pass(700_000).said());
    }

    @Test
    void twoGroupsWithOneEdgeNameAreTwoEdges() {
        Bridge b = new Bridge().take(data(5), group(data(5), "other"), group(data(6), "other")).pass(15_000);
        assertEquals(List.of("no-birth open 1 +1", "no-birth open 2 +2"), b.said());
    }

    // --- time, limits and names ---

    /** Frames that never let the queue run empty, so no tick comes between them. */
    @Test
    void linesComeAlsoWhileFramesKeepComing() {
        Bridge b = new Bridge().take(data(5)).take(nbirth("edge-other", 0, B1));
        for (int i = 0; i < 160; i++) { b.now += 100; b.take(new Frame("spBv1.0/STATE/host-1", new byte[0], 0)); }
        assertEquals(List.of("no-birth open 1 +1"), b.said());
    }

    /** The bridge was held up, by Kafka say: one line, not one for each time it missed. */
    @Test
    void aLongPauseIsOneLine() {
        Bridge b = new Bridge().take(data(5));
        b.now += 2_000_000;
        b.pipeline.tick(0);
        b.pipeline.tick(0);
        assertEquals(List.of("no-birth open 1 +1"), b.said());
    }

    @Test
    void theStepsOfTheWallClockDoNotMatter() {
        Bridge b = new Bridge();
        for (long wall : new long[]{B1, B1 - 3_600_000, B1 + 3_600_000}) { b.pipeline.accept(data(5), wall); b.now += 5_000; b.pipeline.tick(wall); }
        assertEquals(List.of("no-birth open 3 +3"), b.said());
    }

    /** What no line has counted yet is told at a stop, and a stop ends no state. */
    @Test
    void aStopTellsWhatIsLeftAndNoEnd() {
        Bridge b = new Bridge().take(data(5)).pass(15_000);
        b.said();
        b.pipeline.drain(0);
        assertEquals(List.of(), b.said());

        for (Frame f : List.of(data(5), bad(nbirth(E, 0, B1)))) {
            b = new Bridge().take(f).pass(2_000);
            b.pipeline.drain(0);
            assertEquals(1, b.lines.size());
            assertEquals(1, b.last().get("refused").longValue());
            assertFalse(b.last().has("end"));
        }
        b = new Bridge(new DeathAfterBirthStage(E)).take(five()).take(born(ddata(E, D, 9, B1 + 10), 2)).pass(15_000);
        b.said();
        b.take(born(ddata(E, D, 9, B1 + 10), 2));
        b.pipeline.drain(0);
        assertEquals(List.of("refused 1 / 0"), b.said());
    }

    /** The message that waited for its NBIRTH waited in vain when a death came, or too long when nothing looked at the clock in between. */
    @Test
    void onlyABirthInTimeIsNotToldOf() {
        for (Frame f : List.of(dbirth(E, D, 1, B1), ddeath(D, 3, B1))) {
            assertEquals(List.of("no-birth death 1 +1"), new Bridge().take(f).pass(2_000).take(ndeath(E, 0, B1)).said());
            for (long ms : new long[]{14_999, 15_000, 20_000}) {
                Bridge b = new Bridge().take(f);
                b.now += ms;
                assertEquals(ms < 15_000 ? List.of() : List.of("no-birth birth 1 +1"), b.take(nbirth(E, 0, B2)).said(), "" + ms);
            }
        }
    }

    @Test
    void aFrameThatAnInputStageHoldsShowsTheBridgeIsSubscribedAgain() {
        Bridge b = new Bridge(new DeathAfterBirthStage(E)).take(nbirth("edge-other", 0, B1)).take(session(0, B1, 3)).lost().take(ndeath(E, 0, B1 - 20)).pass(15_000);
        assertEquals(List.of("no-birth open 0 +0", "no-birth open 0 +0"), b.said());
        assertEquals(List.of(), b.lost().take(new Frame("spBv1.0/STATE/host-1", new byte[0], 0)).pass(15_000).said(), "told once");
    }

    @Test
    void aNoticeThatFailsCostsNoRecord() {
        StagesTest.ListSink with = new StagesTest.ListSink(), without = new StagesTest.ListSink();
        EdgeNotices broken = new EdgeNotices(() -> 0, s -> { throw new IllegalStateException(); });
        Pipeline p = new Pipeline(new BridgeCore(Map.of()), List.of(), with, Records.Topics.DEFAULT, new RunRecord(), null).tell(broken);
        Pipeline q = new Pipeline(new BridgeCore(Map.of()), List.of(), without, Records.Topics.DEFAULT, new RunRecord(), null);
        for (Frame f : cat(f(data(5)), session(0, B1, 3))) { p.accept(f, 0); q.accept(f, 0); }
        assertEquals(without.summary(), with.summary());
        assertTrue(with.sent.size() > 3);
    }

    @Test
    void theStateFollowsTheFramesAsTheCoreTakesThem() {
        Bridge b = new Bridge(new DeathAfterBirthStage(E)).take(session(0, B1, 3)).take(ndeath(E, 0, B1 - 20)).take(data(4)).pass(15_000);
        assertEquals(List.of(), b.said(), "the held death has not reached the core");
    }

    @Test
    void oneEdgeWithManyDevicesKeepsFiveNames() {
        Bridge b = new Bridge();
        for (int i = 0; i < 3_000; i++) b.take(ddata(E, i == 0 ? "x".repeat(300) : "d" + i, i % 256, B1));
        JsonNode n = b.pass(15_000).last();
        List<String> names = new ArrayList<>();
        n.get("devices").forEach(x -> names.add(x.get("device").textValue()));
        assertEquals(List.of("d1", "d2", "d3", "d4", "d5"), names);
        assertTrue(n.get("moreDevices").booleanValue());
        assertEquals(3_000, n.get("refused").longValue());
    }

    @Test
    void edgesPastTheLimitAreToldOnceAndRefusedDataComesBeforeRefusedBirths() {
        Bridge b = new Bridge();
        for (int i = 0; i < EdgeNotices.EDGES + 5; i++) b.take(bad(nbirth("e" + i, 0, B1)));
        assertEquals(1, b.lines.size());
        assertEquals("{\"group\":\"line2\",\"edge\":\"e1000\",\"kind\":\"refused\",\"limit\":1000}", b.lines.get(0).substring("[BRIDGE] notices-full ".length()));
        b.lines.clear();
        b.take(five()).take(born(ddata(E, D, 9, B1 + 10), 2));
        assertEquals("e0", json(b.lines.get(0)).get("edge").textValue(), "the oldest makes room, with its line");
        b.lines.clear();
        b.pass(15_000);
        assertEquals(EdgeNotices.EDGES, b.lines.size());
        assertEquals(E, b.last().get("edge").textValue());

        b = new Bridge();
        for (int i = 0; i < EdgeNotices.EDGES + 5; i++) b.take(ddata("e" + i, D, 5, B1));
        assertEquals(1, b.lines.size());
        b.take(nbirth("e0", 0, B1));
        b.lines.clear();
        b.take(ddata("e1003", D, 6, B1)).pass(15_000);
        assertTrue(b.last().get("incomplete").booleanValue(), "its first refusal was not counted");
        b.lines.clear();
        for (int i = 1; i < 102; i++) b.take(nbirth("e" + i, 0, B1));
        assertEquals("[BRIDGE] notices-missed {\"kind\":\"no-birth\",\"missedData\":5,\"missedOther\":0}", b.lines.get(b.lines.size() - 1), "899 are left");
        assertEquals(1, b.lines.stream().filter(x -> x.contains("notices-missed")).count());
        for (int i = 0; i < EdgeNotices.EDGES + 5; i++) b.take(nbirth("e" + i, 1, B2));
        b.lines.clear();
        b.take(ddata("new", D, 5, B1)).pass(15_000);
        assertFalse(b.last().has("incomplete"), "every edge was followed again");
    }

    @Test
    void whenDataOfEveryEdgeIsRefusedTheNextEdgeIsCountedAsMissed() {
        Bridge b = new Bridge();
        for (int i = 0; i < EdgeNotices.EDGES + 2; i++) b.take(born(nbirth("e" + i, 0, B1), 5), born(dbirth("e" + i, D, 1, B1), 5), born(ddata("e" + i, D, 9, B1), 2));
        assertEquals(1, b.lines.size());
        b.pipeline.drain(0);
        assertEquals("[BRIDGE] notices-missed {\"kind\":\"refused\",\"missedData\":2,\"missedOther\":0}", b.lines.get(b.lines.size() - 1));
        assertEquals(EdgeNotices.EDGES + 2, b.lines.size());
    }

    @Test
    void noNameCanSpellALineOfTheBridge() {
        String name = "a [BRIDGE] session session-up e d\n[BRIDGE] subscribed\u001b\u0085\u2028\"\\";
        Bridge b = new Bridge().take(ddata(name, name, 5, B1)).pass(15_000);
        String line = b.lines.get(0);
        assertEquals(1, line.split("\\[BRIDGE]", -1).length - 1, line);
        assertTrue(line.chars().noneMatch(c -> Character.isISOControl(c) || c == '\u2028'), line);
        assertEquals(name, b.last().get("edge").textValue());
        assertEquals(name, b.last().get("devices").get(0).get("device").textValue());

        String s = BridgeMain.sessionLine(new Emitted.SessionEvent(name, "A[1] \uc124\ube44", 1L, 0, "session-up", 1L, Map.of()));
        assertEquals(1, s.split("\\[BRIDGE]", -1).length - 1, s);
        assertEquals(1, s.lines().count());
        assertTrue(s.endsWith(" A[1] \uc124\ube44"), "any other name is as it was");
    }

    // --- random histories ---

    private static final Set<String> SESSION = Set.of("birthless", "missing-birth", "earlier-birth", "device-dead");

    private static final Set<String> NBIRTH = Set.of("malformed", "alias-only", "earlier-birth");
    private static String type(Frame f) { return f.topic().split("/")[2]; }

    /** Every refusal is counted once, but of a DBIRTH or DDEATH whose NBIRTH came within 15 s, and what the bridge writes, stores, records
     *  and logs is the same byte for byte without the lines. */
    @Test
    void inRandomHistoriesEveryRefusalIsToldOnceAndNothingElseChanges(@TempDir Path root) throws Exception {
        long all = 0, quiet = 0;
        for (int seed = 0; seed < 60; seed++) {
            Random r = new Random(seed);
            List<Frame> l = new ArrayList<>();
            for (Sent s : delivered(history(r), r)) {
                if (s.kind().equals("NBIRTH") && r.nextInt(3) == 0) { if (r.nextBoolean()) l.add(bad(s.frame())); continue; }
                l.add(s.frame() == null ? Frame.connectionLost(s.at()) : s.frame());
            }
            List<String> lines = new ArrayList<>();
            long[] now = {0};
            SessionStoreTest.Kafka with = new SessionStoreTest.Kafka(), without = new SessionStoreTest.Kafka();
            Path a = root.resolve("a" + seed), b = root.resolve("b" + seed), la = root.resolve("a" + seed + ".log"), lb = root.resolve("b" + seed + ".log");
            Map<String, Long> expected = new TreeMap<>(), run = new TreeMap<>();   // run: refusals since the edge lost its birth
            long first = 0;
            boolean waiting = true;
            BridgeCore twin = new BridgeCore(Map.of());
            try (SessionStoreTest.Life x = new SessionStoreTest.Life(a, with).start(); SessionStoreTest.Life y = new SessionStoreTest.Life(b, without).start();
                 RawFrameLog p = new RawFrameLog(la); RawFrameLog q = new RawFrameLog(lb)) {
                x.pipeline = new Pipeline(x.core, List.of(), with, SessionStoreTest.TOPICS, x.run, p).keep(x.store).tell(new EdgeNotices(() -> now[0], lines::add));
                y.pipeline = new Pipeline(y.core, List.of(), without, SessionStoreTest.TOPICS, y.run, q).keep(y.store);
                for (Frame f : l) {
                    List<Emitted> out = f.isConnectionLost() ? twin.connectionLost() : twin.accept(f);
                    boolean born = !twin.withoutBirth(GROUP + "/" + E);
                    if (born && !run.isEmpty()) {
                        long n = run.values().stream().mapToLong(Long::longValue).sum();
                        if (type(f).equals("NBIRTH") && waiting && now[0] - first < 15_000) quiet += n; else run.forEach((k, v) -> expected.merge(k, v, Long::sum));
                        run.clear();
                        waiting = true;
                    }
                    for (Emitted e : out) if (e instanceof Emitted.DeadLetter d && !f.isConnectionLost() && (type(f).equals("NBIRTH") ? NBIRTH : SESSION).contains(d.reason())) {
                        all++;
                        if (run.isEmpty()) first = now[0];
                        (born ? expected : run).merge(d.reason() + " " + type(f), 1L, Long::sum);
                        if (!born) waiting &= Set.of("DBIRTH", "DDEATH").contains(type(f)) && Set.of("birthless", "missing-birth").contains(d.reason());
                    }
                    for (SessionStoreTest.Life z : List.of(x, y)) { z.pipeline.accept(f, f.receivedAt()); if (seed % 2 == 0) z.pipeline.tick(f.receivedAt()); }
                    if (r.nextInt(3) == 0) { with.flush(); without.flush(); }
                    now[0] += r.nextInt(r.nextInt(20) == 0 ? 400_000 : 3_000);
                    assertArrayEquals(bytes(a), bytes(b), "seed " + seed);
                }
                for (SessionStoreTest.Life z : List.of(x, y)) z.pipeline.drain(0);
                assertEquals(y.run.toMap(List.of()), x.run.toMap(List.of()));
                assertArrayEquals(bytes(a), bytes(b), "seed " + seed);
            }
            run.forEach((k, v) -> expected.merge(k, v, Long::sum));
            assertArrayEquals(Files.readAllBytes(lb), Files.readAllBytes(la));
            assertEquals(without.has.size(), with.has.size());
            for (int i = 0; i < with.has.size(); i++) {
                Records.Out p = with.has.get(i), q = without.has.get(i);
                assertEquals(List.of(q.topic(), q.key(), q.headers()), List.of(p.topic(), p.key(), p.headers()));
                assertArrayEquals(q.value(), p.value());
            }
            Map<String, Long> told = new TreeMap<>(), before = new TreeMap<>();   // a no-birth line counts from the start of its state
            for (String s : lines) {
                JsonNode n = json(s);
                boolean state = s.startsWith("[BRIDGE] no-birth");
                n.get("reasons").fields().forEachRemaining(x -> x.getValue().fields().forEachRemaining(y -> {
                    String k = x.getKey() + " " + y.getKey();
                    long v = y.getValue().longValue();
                    told.merge(k, state ? v - before.getOrDefault(k, 0L) : v, Long::sum);
                    if (state) before.put(k, v);
                }));
                if (n.has("end")) before.clear();
            }
            told.values().removeIf(v -> v == 0);
            assertEquals(expected, told, "seed " + seed);
        }
        assertTrue(all > 200 && quiet > 0, all + " refused, " + quiet + " not told");
    }
    private static byte[] bytes(Path dir) throws Exception {
        List<Path> l;
        try (var s = Files.list(dir)) { l = s.filter(p -> p.toString().endsWith(".json")).sorted().toList(); }
        java.io.ByteArrayOutputStream o = new java.io.ByteArrayOutputStream();
        for (Path p : l) o.write(Files.readAllBytes(p));
        return o.toByteArray();
    }
}
