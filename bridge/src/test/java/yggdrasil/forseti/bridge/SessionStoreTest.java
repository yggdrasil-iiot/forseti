package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.QWireSessionTest.*;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The session store ({@code --session-store}): what Kafka has after a bridge died at any moment and started again. */
class SessionStoreTest {
    static final Map<String, String> ID = Map.of("mqtt", "tcp://a:1883", "clientId", "forseti-bridge");
    static final Records.Topics TOPICS = Records.Topics.DEFAULT;

    static final class Crash extends RuntimeException { private static final long serialVersionUID = 1L; }

    /** A Kafka that acknowledges when the test says so, and a process that can die before a send. */
    static final class Kafka implements Sink {
        final List<Records.Out> has = new ArrayList<>();             // for certain: acknowledged
        final List<Map.Entry<Records.Out, Runnable>> flying = new ArrayList<>();
        int dieAt = Integer.MAX_VALUE;
        @Override public void send(Records.Out r) { send(r, () -> { }); }
        @Override public void send(Records.Out r, Runnable acknowledged) {
            if (dieAt-- <= 0) throw new Crash();
            flying.add(Map.entry(r, acknowledged));
        }
        void acknowledge(int i) { Map.Entry<Records.Out, Runnable> x = flying.remove(i); has.add(x.getKey()); x.getValue().run(); }
        @Override public void flush() { while (!flying.isEmpty()) acknowledge(0); }
        @Override public void close() { }
        List<JsonNode> events() {
            List<JsonNode> l = new ArrayList<>();
            for (Records.Out r : has) if (r.topic().equals(TOPICS.sessions())) l.add(json(r));
            return l;
        }
    }
    static JsonNode json(Records.Out r) { try { return new ObjectMapper().readTree(r.value()); } catch (IOException e) { throw new IllegalStateException(e); } }
    static String text(JsonNode e) {
        JsonNode p = e.get("payload");
        String k = e.get("kind").textValue(), id = k + " " + (e.get("device").textValue().equals(D) ? "D" : "D2") + " " + e.get("birthPublishTs") + " " + e.get("atSeq");
        return p.has("to") && !p.get("to").isNull() ? id + " " + p.get("from") + ".." + p.get("to") + " missing " + p.get("missing") : p.has("from") ? id + " " + p.get("from") : id;
    }

    /** One life of the bridge over a store. */
    static final class Life implements AutoCloseable {
        final Kafka kafka;
        final SessionStoreFile file;
        final SessionStore store;
        final BridgeCore core = new BridgeCore(Map.of());
        final RunRecord run = new RunRecord();
        Pipeline pipeline;
        Life(Path dir, Kafka kafka) throws IOException {
            this.kafka = kafka;
            file = new SessionStoreFile(dir, ID);
            store = new SessionStore(file, TOPICS);
        }
        Life start() throws IOException {
            try { store.recover(kafka, run, null); } catch (Crash e) { file.close(); throw e; }
            pipeline = new Pipeline(core, List.of(), kafka, TOPICS, run, null).keep(store);
            return this;
        }
        void accept(List<Frame> frames) { for (Frame f : frames) pipeline.accept(f, f.receivedAt()); }
        @Override public void close() throws IOException { file.close(); }
    }
    static long from(Life l) throws IOException { return l.file.read().get("sessions").get(0).get("from").longValue(); }
    static List<String> after(Path dir) throws IOException {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) { return k.events().stream().map(SessionStoreTest::text).toList(); }
    }

    @Test
    void aBridgeThatDiedEndsItsOpenSessionsAtTheNextStartOnce(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            k.flush();
            l.pipeline.tick(B2);
            l.pipeline.tick(B2 + 2000);
        }
        assertEquals(List.of("session-down D " + B1 + " 3 " + (B1 + 3000)), after(dir));
        assertEquals(List.of(), after(dir), "the store is empty after that");
    }

    @Test
    void aStopWritesNoEndAndTheNextStartDoes(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            l.pipeline.drain(B2);
        }
        assertEquals(List.of("session-up D " + B1 + " 1"), k.events().stream().map(SessionStoreTest::text).toList());
        assertEquals(List.of("session-down D " + B1 + " 3 " + (B1 + 3000)), after(dir));
    }

    @Test
    void theEndStartsAtWhatKafkaHas(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 1));
            k.flush();
            l.pipeline.tick(B1 + 60_000);
            l.accept(f(ddata(E, D, 2, B1 + 62_000), ddata(E, D, 3, B1 + 63_000)));
            l.pipeline.tick(B1 + 70_000);
            assertEquals(B1 + 1000, from(l));
            k.acknowledge(1);
            l.pipeline.tick(B1 + 70_000);
            assertEquals(B1 + 1000, from(l), "seq 2 is not there yet");
            k.acknowledge(0);
            l.pipeline.tick(B1 + 80_000);
            assertEquals(B1 + 62_000, from(l), "what was sent when the look began");
            l.pipeline.tick(B1 + 90_000);
        }
        assertEquals(List.of("session-down D " + B1 + " 3 " + (B1 + 63_000)), after(dir));
    }

    @Test
    void anEarlierRecordMovesTheStartDownBeforeItIsSent(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            k.flush();
            l.pipeline.tick(B2);
            l.pipeline.tick(B2 + 2000);
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(device("DDATA", E, D, 4, B1 + 4000, scan(B1 + 500)))));
        }
        assertTrue(after(dir).contains("session-down D " + B1 + " 3 " + (B1 + 500)));
    }

    @Test
    void anEarlierRecordSentDuringTheLookHoldsTheStartDown(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            k.flush();
            for (int i = 1; i < 3; i++) l.pipeline.tick(B2 + 5000 * i);
            l.accept(f(ddata(E, D, 4, B1 + 4000)));
            l.pipeline.tick(B2 + 20_000);      // the look has begun: seq 4 is not acknowledged yet
            l.accept(f(device("DDATA", E, D, 5, B1 + 5000, scan(B1 + 2500))));
            k.acknowledge(0);
            l.pipeline.tick(B2 + 20_001);
            assertEquals(B1 + 2500, from(l));
        }
    }

    @Test
    void aLateRecordOfAnEndedSessionIsKeptUntilItArrived(@TempDir Path dir) throws Exception {
        for (boolean sent : new boolean[]{true, false}) {
            Path store = dir.resolve("" + sent);
            Kafka k = new Kafka();
            try (Life l = new Life(store, k).start()) {
                l.accept(cat(seven(), f(born(nbirth(E, 0, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8))));
                k.flush();
                for (int i = 1; i < 4; i++) l.pipeline.tick(B2 + 2000 * i);
                assertEquals(1, l.file.read().get("sessions").size(), "the ended ones are gone");
                Frame late = born(ddata(E, D, 3, B1 + 5000), 7);   // nothing is missing before it: no other event writes the store
                if (sent) l.accept(f(late));
                else { k.dieAt = 0; assertThrows(Crash.class, () -> l.accept(f(late))); }
                if (sent) for (int i = 4; i < 8; i++) l.pipeline.tick(B2 + 2000 * i);
            }
            assertTrue(after(store).contains("session-down D " + B1 + " 3 " + (B1 + 5000)), "sent: " + sent);
        }
    }

    /** DDATA of D whose two members have source times of their own. */
    private static Frame mixed(long seq, long publish, long first, long second) { return edit(device("DDATA", E, D, seq, publish, scan(second)), p -> p.getMetricsBuilder(0).setTimestamp(first)); }

    /** What Kafka has when the bridge dies before it sends the first record of {@code last}, all before it having arrived, and starts again. */
    private static List<JsonNode> diesAt(Path dir, List<Frame> before, Frame last) throws IOException {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(before);
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(B2 + 1_000_000 + 2000 * i);
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(last)));
        }
        k.dieAt = Integer.MAX_VALUE;
        try (Life l = new Life(dir, k).start()) { }
        return k.events();
    }

    @Test
    void everyMemberOfAMessageIsCovered(@TempDir Path dir) throws Exception {
        List<JsonNode> e = diesAt(dir, session(0, B1, 3), mixed(4, B1 + 5000, B1 + 2200, B1 + 4000));
        assertTrue(covered(e, D, B1 + 2200) && covered(e, D, B1 + 4000), e.toString());
    }

    @Test
    void aMemberSentDuringTheLookHoldsTheStartDown(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            k.flush();
            for (int i = 1; i < 3; i++) l.pipeline.tick(B2 + 5000 * i);
            l.accept(f(ddata(E, D, 4, B1 + 4000)));
            l.pipeline.tick(B2 + 20_000);
            l.accept(f(mixed(5, B1 + 5000, B1 + 2500, B1 + 4900)));
            l.accept(f(mixed(6, B1 + 6000, B1 + 3500, B1 + 4100)));
            k.acknowledge(0);
            l.pipeline.tick(B2 + 20_001);
            assertEquals(B1 + 3500, from(l));
            k.flying.clear();
        }
        try (Life l = new Life(dir, k).start()) { }
        for (long t : new long[]{2500, 4900, 3500, 4100}) assertTrue(covered(k.events(), D, B1 + t), t + ": " + k.events());
    }

    @Test
    void aMemberOfLongAgoDoesNotPutTheSessionOutside(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            for (int i = 4; i < 60; i++) { l.accept(f(mixed(i, B1 + 1000L * i + 50, B1 - 3_600_000, B1 + 1000L * i))); k.flush(); l.pipeline.tick(B1 + 1000L * i); }
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(mixed(60, B1 + 60_050, B1 - 3_600_000, B1 + 60_000))));
        }
        List<String> out = after(dir);
        assertEquals(2, out.size(), out.toString());
        assertTrue(out.contains("seq-gap D " + B1 + " 59 " + (B1 - 3_600_000) + ".." + (B1 - 3_599_000) + " missing 0"), out.toString());
        assertTrue(out.contains("session-down D " + B1 + " 59 " + (B1 + 59_000)), out.toString());
    }

    @Test
    void aValueThatChangedOnceInTheSessionDoesNotHoldTheStart(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            for (int i = 4; i < 60; i++) {
                l.accept(f(mixed(i, B1 + 1000L * i + 50, B1 + 3500, B1 + 1000L * i)));
                if (i % 2 == 0) l.pipeline.tick(B1 + 1000L * i);                        // a look begins, and the next message comes before its end
                else { k.flush(); l.pipeline.tick(B1 + 1000L * i); }
            }
            l.accept(f(mixed(60, B1 + 60_050, B1 + 3500, B1 + 60_000)));
            l.pipeline.tick(B1 + 62_000);
            l.accept(f(mixed(61, B1 + 61_050, B1 + 3500, B1 + 61_000)));
            k.acknowledge(0);
            l.pipeline.tick(B1 + 62_001);
            assertEquals(B1 + 60_000, from(l));
            k.flying.clear();
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(mixed(62, B1 + 62_050, B1 + 3500, B1 + 62_000))));
        }
        List<String> out = after(dir);
        assertTrue(out.contains("session-down D " + B1 + " 60 " + (B1 + 60_000)), out.toString());
        assertTrue(out.stream().anyMatch(x -> x.startsWith("seq-gap D " + B1 + " 60 " + (B1 + 3500) + "..")), out.toString());
    }

    @Test
    void aQuietDeviceHasNoGapOfTheTimeItWasQuiet(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(seven());
            l.accept(f(born(mixed(3, B1 + 2000, B1 - 7_200_000, B1 + 1900), 7)));
            for (int i = 4; i < 200; i++) {   // the other device is ahead: each of its spots has the store written
                long now = B1 + 10_000L * i;
                l.accept(f(born(device("DDATA", E, D2, i, now, scan(now + 60_000)), 7)));
                k.flush();
                l.pipeline.tick(now);
            }
        }
        String gap = after(dir).stream().filter(x -> x.startsWith("seq-gap D " + B1)).findFirst().orElseThrow();
        assertEquals("seq-gap D " + B1 + " 3 " + (B1 - 7_200_000) + ".." + (B1 - 7_200_000 + SessionStore.SPOT_MAX_MS) + " missing 0", gap);
    }

    @Test
    void aMemberAtTheLargestTimeIsCovered(@TempDir Path dir) throws Exception {
        for (long below : new long[]{0, 100}) {
            long at = Records.MAX_SAFE - below;
            List<JsonNode> e = diesAt(dir.resolve("" + below), session(0, B1, 3), mixed(4, B1 + 5000, at, B1 + 4000));
            assertTrue(covered(e, D, at), e.toString());
        }
    }

    @Test
    void theSessionBornInTheSameMillisecondBeforeDoesNotCloseTheEnd(@TempDir Path dir) throws Exception {
        List<Frame> before = f(nbirth(E, 1, B1), device("DBIRTH", E, D, 1, B1, scan(B1)), Frame.connectionLost(B1), nbirth(E, 2, B1), device("DBIRTH", E, D, 1, B1, scan(B1)));
        List<JsonNode> e = diesAt(dir, before, device("DDATA", E, D, 2, B1 + 20, scan(B1 + 10)));
        assertTrue(covered(e, D, B1 + 10) && covered(e, D, B1) && covered(e, D, B1 + 1_000_000), e.toString());
    }

    private static List<Frame> again(long bdSeq, long birth) { return f(nbirth(E, bdSeq, birth), device("DBIRTH", E, D, 1, birth, scan(birth))); }

    @Test
    void aRecordOfASessionBornInTheSameMillisecondIsCoveredAfterItsDeathToo(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(cat(again(1, B1), f(Frame.connectionLost(B1)), again(2, B1)));
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(B1 + 2000 * i);
            l.accept(f(device("DDATA", E, D, 2, B1 + 20, scan(B1 + 10))));
            k.flying.clear();
            l.accept(f(ddeath(D, 3, B1 + 30)));
            k.flush();
        }
        try (Life l = new Life(dir, k).start()) { }
        assertTrue(covered(k.events(), D, B1 + 10), k.events().toString());
    }

    @Test
    void aRecordSentBeforeTheStartWentBackToTheBirthIsCovered(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(cat(again(1, B1), f(Frame.connectionLost(B1), nbirth(E, 2, B1), device("DBIRTH", E, D, 1, B1 + 10, scan(B1 + 5)))));
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(B1 + 2000 * i);
            l.accept(f(device("DDATA", E, D, 2, B1 + 2010, scan(B1 + 2000))));
            k.flying.clear();
            l.accept(f(device("DDATA", E, D, 3, B1 + 2020, scan(B1)), ddeath(D, 4, B1 + 2100)));
            k.flush();
        }
        try (Life l = new Life(dir, k).start()) { }
        assertTrue(covered(k.events(), D, B1 + 2000), k.events().toString());
    }

    @Test
    void aBirthOfTheSameMillisecondBeforeTheLastOneCountsToo(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) { l.accept(cat(again(1, B1), f(Frame.connectionLost(B1)), again(2, B1), f(Frame.connectionLost(B1)))); l.pipeline.drain(B1); }
        try (Life l = new Life(dir, k).start()) {
            l.accept(again(2, B1));
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(B1 + 2000 * i);
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(device("DDATA", E, D, 2, B1 + 20, scan(B1 + 10)))));
        }
        k.dieAt = Integer.MAX_VALUE;
        try (Life l = new Life(dir, k).start()) { }
        assertTrue(covered(k.events(), D, B1 + 10) && covered(k.events(), D, B1 + 1_000_000), k.events().toString());
    }

    @Test
    void lateRecordsOfASessionThatLeftTheStoreAreCoveredWhenItsEndClosesAtOnce(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            long t = B1 + 3000;
            l.accept(f(born(nbirth(E, 1, B1), 7), born(device("DBIRTH", E, D, 1, B1, scan(B1)), 7), Frame.connectionLost(B1),
                born(nbirth(E, 2, B1), 8), born(device("DBIRTH", E, D, 1, B1, scan(B1)), 8),
                born(nbirth(E, 3, t), 9), born(device("DBIRTH", E, D, 1, t, scan(t)), 9)));
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(t + 2000 * i);
            assertEquals(1, l.file.read().get("sessions").size(), "the ended ones are gone");
            l.accept(f(born(device("DDATA", E, D, 2, B1 + 10, scan(B1)), 8)));
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(born(device("DDATA", E, D, 3, B1 + 2010, scan(B1 + 2000)), 8))));
        }
        k.flying.clear();
        k.dieAt = Integer.MAX_VALUE;
        try (Life l = new Life(dir, k).start()) { }
        assertTrue(covered(k.events(), D, B1 + 2000), k.events().toString());
    }

    @Test
    void theSameMillisecondIsSeenOverARestart(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) { l.accept(again(1, B1)); l.pipeline.drain(B1); }
        try (Life l = new Life(dir, k).start()) {
            l.accept(again(2, B1));
            k.flush();
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(f(device("DDATA", E, D, 2, B1 + 20, scan(B1 + 10)))));
        }
        k.dieAt = Integer.MAX_VALUE;
        try (Life l = new Life(dir, k).start()) { }
        assertTrue(covered(k.events(), D, B1 + 10) && covered(k.events(), D, B1 + 1_000_000), k.events().toString());
    }

    @Test
    void theEndOfASessionBornInTheSameMillisecondAtTheLargestTimeIsValid(@TempDir Path dir) throws Exception {
        try (Life l = new Life(dir, new Kafka()).start()) { l.accept(cat(again(1, Records.MAX_SAFE), f(Frame.connectionLost(B1)), again(2, Records.MAX_SAFE))); }
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) { }
        for (JsonNode e : k.events()) for (JsonNode v : e.get("payload")) assertTrue(!v.isIntegralNumber() || v.longValue() <= Records.MAX_SAFE, e.toString());
    }

    @Test
    void aWaitingGapEndsWhereTheEndOfItsSessionStarts(@TempDir Path dir) throws Exception {
        try (Life l = new Life(dir, new Kafka()).start()) { l.accept(cat(again(1, B1), f(Frame.connectionLost(B1)), again(2, B1), f(device("DDATA", E, D, 3, B1 + 20, scan(null))))); }
        List<String> out = after(dir);
        assertTrue(out.contains("session-down D " + B1 + " 1 " + (B1 + 1)), out.toString());
        assertTrue(out.contains("seq-gap D " + B1 + " 3 " + B1 + ".." + (B1 + 1) + " missing 1"), out.toString());
    }

    @Test
    void anEndedSessionOfTheSameMillisecondStillClosesAtTheNextOne(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            for (int s = 1; s < 4; s++) l.accept(f(nbirth(E, s, B1), device("DBIRTH", E, D, 1, B1, scan(B1)), Frame.connectionLost(B1)));
        }
        Kafka again = new Kafka();
        try (Life l = new Life(dir, again).start()) { }
        assertTrue(again.events().stream().noneMatch(e -> e.get("kind").textValue().equals("session-down") && e.get("payload").get("from").longValue() > B1), again.events().toString());
    }

    @Test
    void everyLateRecordOfAnEndedSessionHoldsIt(@TempDir Path dir) throws Exception {
        for (Long time : new Long[]{null, B1 + 5900}) {
            Kafka k = new Kafka();
            try (Life l = new Life(dir.resolve("" + time), k).start()) {
                l.accept(cat(seven(), eight()));
                k.flush();
                for (int i = 1; i < 4; i++) l.pipeline.tick(B2 + 5000 * i);
                assertEquals(2, l.file.read().get("sessions").size());
                l.accept(f(born(ddata(E, D, 3, B1 + 5000), 7)));
                l.pipeline.tick(B2 + 30_000);                                     // the look waits for it
                l.accept(f(born(device("DDATA", E, D, 4, B1 + 6000, scan(time)), 7)));
                k.acknowledge(0);
                l.pipeline.tick(B2 + 30_001);
                assertEquals(3, l.file.read().get("sessions").size(), "the second is not acknowledged: " + time);
            }
        }
    }

    @Test
    void aRecordWithoutATimeHoldsItsSessionToo(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(seven());
            k.flush();
            l.pipeline.tick(B1 + 2000);
            l.accept(f(born(ddata(E, D2, 3, B1 + 3000), 7)));
            l.pipeline.tick(B1 + 5000);                                       // the look waits for seq 3
            l.accept(f(born(device("DDATA", E, D, 4, B1 + 4000, scan(null)), 7)));
            l.accept(eight());
            k.acknowledge(0);
            l.pipeline.tick(B1 + 5001);
            assertEquals(4, l.file.read().get("sessions").size(), "seq 4 is not acknowledged");
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(B2 + 5000 * i);
            assertEquals(2, l.file.read().get("sessions").size());
        }
    }

    @Test
    void oneMemberFarAheadLeavesTheStoreOnceItArrived(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(session(0, B1, 3));
            l.accept(f(mixed(4, B1 + 4050, B1 + 90_000_000_000L, B1 + 4000)));
            assertEquals(1, l.file.read().get("sessions").get(0).get("spots").size());
            for (int i = 5; i < 12; i++) { l.accept(f(ddata(E, D, i, B1 + 1000L * i))); k.flush(); l.pipeline.tick(B1 + 1000L * i); }
        }
        assertEquals(List.of("session-down D " + B1 + " 11 " + (B1 + 11_000)), after(dir));
    }

    @Test
    void aLateRecordAheadOfTheNextBirthIsCoveredAndItsEndCloses(@TempDir Path dir) throws Exception {
        Frame late = born(device("DDATA", E, D, 3, B1 + 5000, scan(B2 + 50_000)), 7);
        List<JsonNode> e = diesAt(dir, cat(seven(), eight(), f(born(ddata(E, D, 3, B2 + 90_000), 8))), late);
        assertTrue(covered(e, D, B2 + 50_000), e.toString());
        JsonNode down = e.stream().filter(x -> x.get("kind").textValue().equals("session-down") && x.get("birthPublishTs").longValue() == B1).reduce((a, b) -> b).orElseThrow();
        assertEquals(B1 + 5000, down.get("payload").get("from").longValue(), "before the next birth, which closes it");
    }

    @Test
    void aRecordBehindTheNextBirthIsCovered(@TempDir Path dir) throws Exception {
        for (long source : new long[]{B2, B2 + 300}) {   // in the millisecond of the birth, and after it
            Path store = dir.resolve("" + source);
            Kafka k = new Kafka();
            try (Life l = new Life(store, k).start()) {
                l.accept(seven());
                k.flush();
                for (int i = 1; i < 4; i++) l.pipeline.tick(B1 + 2000 * i);
                l.accept(f(born(device("DDATA", E, D, 3, B2, scan(source)), 7)));
                k.flying.clear();                        // it never arrives
                l.accept(f(born(nbirth(E, 0, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8)));
                k.flush();
            }
            try (Life l = new Life(store, k).start()) { }
            assertTrue(covered(k.events(), D, source), source - B2 + ": " + k.events());
        }
    }

    @Test
    void aMemberThatIsAlwaysAheadOrBehindDoesNotCostAWriteForEachMessage(@TempDir Path dir) throws Exception {
        for (long off : new long[]{5000, -4000}) {
            Path store = dir.resolve("" + off);
            Kafka k = new Kafka();
            try (Life l = new Life(store, k).start()) {
                l.accept(f(nbirth(E, 0, B1)));
                for (int i = 0; i < 20; i++) l.accept(f(device("DBIRTH", E, D + i, 1 + i, B1 + 100, scan(B1 + 100))));
                long before = (Long) l.store.record().get("writes");
                for (int i = 0; i < 400; i++) {          // each of 20 devices every 2 s
                    long now = B1 + 10_000 + 100 * i;
                    l.accept(f(edit(device("DDATA", E, D + i % 20, (21 + i) % 256, now, scan(now - 10)), p -> p.getMetricsBuilder(0).setTimestamp(now + off))));
                    k.flush();
                    l.pipeline.tick(now);
                }
                long writes = (Long) l.store.record().get("writes") - before;
                assertTrue(writes < 150, writes + " writes in 40 s");
                l.pipeline.drain(B2);
                assertEquals(0, l.file.read().get("sessions").get(0).get("spots").size(), "nothing is on the way after a stop");
            }
        }
    }

    @Test
    void aDeviceBornAgainInTheSameMillisecondStaysInTheStore(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(cat(seven(), f(born(nbirth(E, 0, B1), 8), born(dbirth(E, D, 1, B1 + 1000), 8))));
            assertEquals(List.of(D), l.core.open(l.core.edges().iterator().next()).stream().map(BridgeCore.Open::device).toList());
            k.flush();
            for (int i = 1; i < 4; i++) l.pipeline.tick(B2 + 2000 * i);
        }
        assertTrue(after(dir).stream().anyMatch(x -> x.startsWith("session-down D " + B1)));
    }

    @Test
    void aGapThatBeginsIsInTheStoreAtOnce(@TempDir Path dir) throws Exception {
        try (Life l = new Life(dir, new Kafka()).start()) { l.accept(cat(session(0, B1, 3), f(device("DDATA", E, D, 6, B1 + 4000, scan(null))))); }
        assertTrue(after(dir).stream().anyMatch(x -> x.startsWith("seq-gap D " + B1 + " 6 ")), "without any look");
    }

    @Test
    void anEventNotAcknowledgedIsWrittenAgain(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            k.dieAt = 0;
            assertThrows(Crash.class, () -> l.accept(session(0, B1, 1)));
        }
        List<String> again = after(dir);
        assertEquals("session-up D " + B1 + " 1", again.get(0));
        assertEquals("session-down D " + B1 + " 1 " + (B1 + 1000), again.get(again.size() - 1));
    }

    @Test
    void aGapThatWaitsForItsEndIsWrittenUpToTheEndOfItsSession(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(cat(session(0, B1, 1), f(device("DDATA", E, D, 4, B1 + 4000, scan(null)))));
            k.flush();
            l.pipeline.tick(B2);
        }
        List<String> out = after(dir);
        assertEquals(2, out.size(), out.toString());
        assertTrue(out.get(0).startsWith("seq-gap D " + B1 + " 4 ") && out.get(0).endsWith("missing 2"), out.toString());
    }

    @Test
    void theTimeAfterASignalledBirthIsAGapAtTheNextStart(@TempDir Path dir) throws Exception {
        Kafka k = new Kafka();
        try (Life l = new Life(dir, k).start()) {
            l.accept(cat(signalled(), f(born(ddata(E, D, 5, B1 + 5000), 7))));
            l.pipeline.drain(B2);
        }
        List<String> out = after(dir);
        assertTrue(out.contains("seq-gap D " + B1 + " 5 " + (B1 + 1000) + ".." + (B1 + 5000) + " missing 2"), out.toString());
        assertTrue(out.stream().anyMatch(x -> x.startsWith("seq-gap D2 " + B1)) && out.stream().filter(x -> x.startsWith("session-down")).count() == 2, out.toString());
    }

    @Test
    void aStoreOfAnotherInputADamagedOneAndOneInUseAreRefused(@TempDir Path dir) throws Exception {
        try (Life l = new Life(dir, new Kafka()).start()) {
            l.accept(session(0, B1, 1));
            assertThrows(IOException.class, () -> new SessionStoreFile(dir, ID), "in use");
        }
        try (SessionStoreFile other = new SessionStoreFile(dir, Map.of("mqtt", "tcp://b:1883", "clientId", "forseti-bridge"))) { assertThrows(SessionStoreFile.Unusable.class, other::read); }
        Path file = dir.resolve("sessions.json");
        byte[] good = Files.readAllBytes(file);
        for (int i : new int[]{0, good.length / 2, good.length - 1}) {
            byte[] bad = good.clone();
            bad[i] ^= 1;
            Files.write(file, bad);
            try (SessionStoreFile x = new SessionStoreFile(dir, ID)) { assertThrows(SessionStoreFile.Unusable.class, x::read); }
        }
        for (int n : new int[]{0, 10, good.length - 5}) {
            Files.write(file, java.util.Arrays.copyOf(good, n));
            try (SessionStoreFile x = new SessionStoreFile(dir, ID)) { assertThrows(SessionStoreFile.Unusable.class, x::read); }
        }
        try (SessionStoreFile x = new SessionStoreFile(dir, ID)) {
            assertTrue(Files.exists(x.setAside()));
            assertNull(x.read());
        }
    }

    @Test
    void aHalfWrittenNextFileIsNotRead(@TempDir Path dir) throws Exception {
        try (Life l = new Life(dir, new Kafka()).start()) { l.accept(session(0, B1, 1)); }
        Files.writeString(dir.resolve("sessions.json.next"), "half");
        assertTrue(after(dir).contains("session-down D " + B1 + " 1 " + (B1 + 1000)));
    }

    // --- a crash at any moment of a random history ---

    /** The time the engine takes as unknown for a device (core Sessions: an end closes at the next session-up of another session). */
    static boolean covered(List<JsonNode> events, String device, long at) {
        for (JsonNode e : events) if (e.get("device").textValue().equals(device)) {
            JsonNode p = e.get("payload");
            String kind = e.get("kind").textValue();
            for (String x : List.of("from", "to")) assertTrue(!p.has(x) || p.get(x).isNull() || p.get(x).longValue() <= Records.MAX_SAFE, "the engine refuses " + e);
            if (kind.equals("seq-gap") && at >= Math.min(p.get("from").longValue(), p.get("to").longValue()) && at <= Math.max(p.get("from").longValue(), p.get("to").longValue())) return true;
            long from = kind.equals("session-down") ? p.get("from").longValue() : kind.equals("session-ambiguous") && !p.get("detectedEventTime").isNull() ? p.get("detectedEventTime").longValue() : Long.MAX_VALUE;
            if (at < from) continue;
            long low = Math.max(from, e.get("birthPublishTs").isNull() ? from : e.get("birthPublishTs").longValue()), end = Long.MAX_VALUE;
            for (JsonNode u : events) if (u.get("kind").textValue().equals("session-up") && u.get("device").textValue().equals(device)
                && !(u.get("birthPublishTs").equals(e.get("birthPublishTs")) && u.get("bdSeq").equals(e.get("bdSeq")))) {
                long up = u.get("payload").get("at").longValue();
                if (up >= low) end = Math.min(end, up);
            }
            if (at < end) return true;
        }
        return false;
    }

    @Test
    void afterACrashAnywhereNoRecordIsMissingUnseenAndNoSessionStaysOpen(@TempDir Path root) throws Exception {
        int crashes = 0, lost = 0;
        for (int seed = 0; seed < 150; seed++) {
            Random r = new Random(seed);
            List<Sent> l = delivered(history(r), r);
            if (l.size() > 80) l = l.subList(0, 80);
            if (seed % 2 == 1) l = l.stream().map(s -> !s.kind().equals("DDATA") ? s   // members with source times of their own
                : new Sent(edit(s.frame(), p -> p.getMetricsBuilder(0).setTimestamp(p.getMetrics(0).getTimestamp() - r.nextInt(400))), s.kind(), s.device(), s.birth(), s.seq(), s.first(), s.at())).toList();
            Path dir = root.resolve("s" + seed);
            Kafka k = new Kafka();
            k.dieAt = r.nextInt(2 * l.size());
            List<Emitted> made = new ArrayList<>();
            List<String> open = new ArrayList<>();
            try (Life a = new Life(dir, k).start()) {
                // what the core makes, whether or not it is sent
                BridgeCore twin = new BridgeCore(Map.of());
                try {
                    for (Sent s : l) {
                        Frame x = s.frame() == null ? Frame.connectionLost(s.at()) : s.frame();
                        made.addAll(x.isConnectionLost() ? twin.connectionLost() : twin.accept(x));
                        a.pipeline.accept(x, s.at() * 20);
                        while (!k.flying.isEmpty() && r.nextInt(3) > 0) k.acknowledge(r.nextInt(Math.min(3, k.flying.size())));
                    }
                    if (r.nextBoolean()) a.pipeline.drain(0);
                } catch (Crash e) { crashes++; }
                for (String e : a.core.edges()) for (BridgeCore.Open o : a.core.open(e)) open.add(o.device());
            }
            while (!k.flying.isEmpty()) if (r.nextBoolean()) k.acknowledge(0); else k.flying.remove(0);   // some arrived, some did not
            k.dieAt = r.nextInt(6);
            try (Life b = new Life(dir, k).start()) { } catch (Crash e) { k.flying.clear(); }          // the recovery can die too
            k.dieAt = Integer.MAX_VALUE;
            try (Life b = new Life(dir, k).start()) { }
            List<JsonNode> has = k.events();
            Map<String, Integer> sent = new TreeMap<>();
            for (Records.Out x : k.has) sent.merge(x.topic() + new String(x.value()), 1, Integer::sum);
            long end = B1 + 1_000_000_000L;
            for (Emitted e : made) {
                Records.Out x = Records.encode(e, TOPICS);
                if (sent.containsKey(x.topic() + new String(x.value()))) continue;
                if (e instanceof Emitted.SessionEvent) fail("seed " + seed + ": never written: " + text(json(x)));
                if (!(e instanceof Emitted.ProcessMessage m) || m.eventTime() == null) continue;
                lost++;
                for (Emitted.Member y : m.members()) assertTrue(covered(has, m.device(), y.sourceTs()), "seed " + seed + ": missing unseen: " + m + " in " + has.stream().map(SessionStoreTest::text).toList());
            }
            for (String d : open)
                assertTrue(covered(has, d, end), "seed " + seed + ": " + d + " is open for ever: " + has.stream().map(SessionStoreTest::text).toList());
        }
        assertTrue(crashes > 40 && lost > 40, crashes + " crashes, " + lost + " lost records");
    }
}
