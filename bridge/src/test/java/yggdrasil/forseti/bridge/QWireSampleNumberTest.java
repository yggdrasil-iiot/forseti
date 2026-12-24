package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertyValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.input.Inputs;

/** Muninn's Q-wire v2 draft on the bridge's side (sample numbers, replayed samples, W22), and the bridge's own lost connection. The
 *  payloads are built here from the contract text. */
class QWireSampleNumberTest {
    static final String STREAM = "0f8fad5b-d9cb-469f-a165-70867728950e";

    /** {@code scan(ts)} with v2 properties on every metric; {@code sha} null for a live message. */
    static List<Metric> numbered(long ts, Object stream, Object seq, String sha) {
        List<Metric> l = scan(ts);
        for (Metric m : l) number(m, stream, seq, sha);
        return l;
    }
    static Metric number(Metric m, Object stream, Object seq, String sha) {
        try {
            if (stream != null) m.getProperties().setProperty("sample_stream", new PropertyValue<>(PropertyDataType.String, (String) stream));
            if (seq instanceof Long n) m.getProperties().setProperty("sample_seq", new PropertyValue<>(PropertyDataType.Int64, n));
            if (seq instanceof BigInteger n) m.getProperties().setProperty("sample_seq", new PropertyValue<>(PropertyDataType.UInt64, n));
            if (sha != null) {
                m.getProperties().setProperty("definition_sha256", new PropertyValue<>(PropertyDataType.String, sha));
                m.setHistorical(true);
            }
            return m;
        } catch (Exception e) { throw new IllegalStateException(e); }
    }
    static Frame live(long seq, long ts, long n) { return device("DDATA", E, D, seq, ts + 50, numbered(ts, STREAM, n, null)); }
    static Frame replay(long seq, long ts, long n) { return device("DDATA", E, D, seq, B1 + 90_000, numbered(ts, STREAM, n, DEF_SHA)); }

    static List<Emitted> feed(BridgeCore core, Frame... frames) {
        List<Emitted> out = new ArrayList<>();
        for (Frame f : frames) out.addAll(core.accept(f));
        return out;
    }
    static BridgeCore born(int lastSeq) {
        BridgeCore core = new BridgeCore(Map.of());
        for (Frame f : session(0, B1, lastSeq)) core.accept(f);
        return core;
    }
    static <T extends Emitted> List<T> of(Class<T> c, List<Emitted> l) { return l.stream().filter(c::isInstance).map(c::cast).toList(); }

    @Test
    void aNumberedSampleAfterALostWrapIsAGapNotAMissingBirth() throws Exception {
        List<Emitted> out = feed(born(254), live(0, B1 + 300_000, 41), live(1, B1 + 301_000, 42));   // 255 was lost
        assertEquals(2, of(Emitted.ProcessMessage.class, out).size());
        assertEquals(0, of(Emitted.DeadLetter.class, out).size());
        assertEquals(1, out.size() - 2, "one seq-gap");
    }

    @Test
    void aLossOfExactly256MessagesShowsOnlyInTheNumber() throws Exception {
        List<Emitted> out = feed(born(2), live(3, B1 + 3000, 41), live(4, B1 + 260_000, 298));
        assertEquals(2, out.size(), "seq sees no gap");
        List<Emitted.ProcessMessage> ms = of(Emitted.ProcessMessage.class, out);
        assertEquals(256, ms.get(1).sample().seq() - ms.get(0).sample().seq() - 1);
    }

    @Test
    void sampledAtAloneIsABrokenNumber() throws Exception {
        List<Metric> l = scan(B1 + 3000);
        l.get(0).getProperties().setProperty("sampled_at", new PropertyValue<>(PropertyDataType.UInt64, BigInteger.ONE));
        List<Emitted> out = feed(born(2), device("DDATA", E, D, 3, B1 + 3050, l));
        assertEquals(0, of(Emitted.ProcessMessage.class, out).size());
        assertEquals("malformed-sample-number", of(Emitted.DeadLetter.class, out).get(0).reason());
    }

    @Test
    void theNumberReachesTheRecordAndTheCoreStillReadsIt() throws Exception {
        List<Emitted> out = feed(born(2), live(3, B1 + 3000, 41), replay(4, B1 - 5000, 7));
        List<Emitted.ProcessMessage> ms = of(Emitted.ProcessMessage.class, out);
        JsonNode a = new ObjectMapper().readTree(Records.message(ms.get(0))), b = new ObjectMapper().readTree(Records.message(ms.get(1)));
        assertEquals(STREAM, a.get("sampleStream").textValue());
        assertEquals(41, a.get("sampleSeq").longValue());
        assertFalse(a.has("isHistorical"));
        assertEquals(7, b.get("sampleSeq").longValue());
        assertTrue(b.get("isHistorical").booleanValue());
        Inputs.ProcessMessage parsed = (Inputs.ProcessMessage) InputParser.parse("ot.messages", b);
        assertEquals(2, parsed.members().size());
        assertEquals(0, parsed.rejectedMembers().size());
    }

    @Test
    void aV1RecordKeepsItsBytes() {
        Emitted.ProcessMessage m = of(Emitted.ProcessMessage.class, feed(born(2), ddata(E, D, 3, B1 + 3000))).get(0);
        assertNull(m.sample());
        assertFalse(new String(Records.message(m)).contains("ample"));
    }

    static Stream<List<Metric>> broken() {
        long t = B1 + 3000;
        List<Metric> partFlag = numbered(t, STREAM, 1L, null), partNumber = numbered(t, STREAM, 1L, null), partMissing = numbered(t, STREAM, 1L, null);
        number(partFlag.get(1), STREAM, 1L, DEF_SHA);
        number(partNumber.get(1), STREAM, 2L, null);
        partMissing.set(1, scan(t).get(1));
        List<Metric> flagOnly = scan(t);
        for (Metric m : flagOnly) m.setHistorical(true);
        List<Metric> noHash = numbered(t, STREAM, 1L, null);
        for (Metric m : noHash) m.setHistorical(true);
        return Stream.of(numbered(t, null, 1L, null), numbered(t, STREAM, null, null), numbered(t, STREAM.toUpperCase(), 1L, null),
            numbered(t, STREAM, -1L, null), numbered(t, STREAM, Records.MAX_SAFE + 1, null), numbered(t, STREAM, BigInteger.ONE, null),
            partFlag, partNumber, partMissing, flagOnly, noHash, numbered(t, STREAM, 1L, "ab".repeat(32)));
    }

    @ParameterizedTest @MethodSource("broken")
    void aBrokenNumberCostsTheMessageButNotItsSeq(List<Metric> metrics) {
        List<Emitted> out = feed(born(2), device("DDATA", E, D, 3, B1 + 3050, metrics), live(4, B1 + 4000, 2));
        assertEquals(List.of("malformed-sample-number"), of(Emitted.DeadLetter.class, out).stream().map(Emitted.DeadLetter::reason).toList());
        assertEquals(1, of(Emitted.ProcessMessage.class, out).size());
        assertEquals(List.of(), of(Emitted.SessionEvent.class, out), "seq 3 was counted: no gap at 4");
    }

    @Test
    void aReplayedTimeIsNeitherTheLastObservationNorTheEndOfAGap() {
        // seq 3 lost, a replay at 4, then the live 5: the gap runs from the live 2 to the live 5.
        List<Emitted> out = feed(born(2), replay(4, B1 - 5000, 7), live(5, B1 + 5000, 43), ndeath(E, 0, B1 + 6000));
        List<Emitted.SessionEvent> ev = of(Emitted.SessionEvent.class, out);
        assertEquals(List.of("seq-gap", "session-down"), ev.stream().map(Emitted.SessionEvent::kind).toList());
        assertEquals(Map.of("from", B1 + 2000, "to", B1 + 5000, "missing", 1L), ev.get(0).payload());
        assertEquals(4L, ev.get(0).atSeq());
        assertEquals(B1 + 5000, ev.get(1).payload().get("from"));
        // a replay as the very last message does not move the end of the session back
        List<Emitted> last = feed(born(3), replay(4, B1 - 5000, 7), ndeath(E, 0, B1 + 6000));
        assertEquals(B1 + 3000, of(Emitted.SessionEvent.class, last).get(0).payload().get("from"));
    }

    @Test
    void theBridgesOwnLostConnectionClosesEverySessionAndTrustsNothingUntilABirth() {
        BridgeCore core = born(3);
        List<Emitted> lost = core.connectionLost();
        assertEquals(1, lost.size());
        Emitted.SessionEvent down = (Emitted.SessionEvent) lost.get(0);
        assertEquals("session-down " + E + " " + D + " " + B1 + " 3", down.kind() + " " + down.edge() + " " + down.device() + " " + down.birthPublishTs() + " " + down.atSeq());
        assertEquals(B1 + 3000, down.payload().get("from"));
        assertEquals(List.of(), core.connectionLost(), "once");
        // exactly 256 messages later the seq looks continuous; it is still not trusted
        assertEquals(List.of("birthless"), of(Emitted.DeadLetter.class, feed(core, ddata(E, D, 4, B1 + 260_000))).stream().map(Emitted.DeadLetter::reason).toList());
        List<Emitted> next = feed(core, nbirth(E, 1, B2), dbirth(E, D, 1, B2 + 1000), ddata(E, D, 2, B2 + 2000), ndeath(E, 0, B1 - 20));
        assertEquals(List.of("session-up"), of(Emitted.SessionEvent.class, next).stream().map(Emitted.SessionEvent::kind).toList());
        assertEquals(1, of(Emitted.ProcessMessage.class, next).size());
        assertEquals(List.of("repeat-death"), of(Emitted.DeadLetter.class, next).stream().map(Emitted.DeadLetter::reason).toList(),
            "the old connection's late Will opens nothing on the new session");
    }

    @Test
    void theLossIsProcessedInArrivalOrder() {
        StagesTest.ListSink sink = new StagesTest.ListSink();
        RunRecord run = new RunRecord();
        Pipeline p = new Pipeline(new BridgeCore(Map.of()), List.of(), sink, Records.Topics.DEFAULT, run, null);
        FrameQueue q = new FrameQueue(100, 100);
        for (Frame f : session(0, B1, 3)) q.offer(f);
        q.offer(Frame.connectionLost(B1 + 3500));
        for (Frame f : session(1, B2, 2)) q.offer(f);
        for (Frame f = q.pollNow(); f != null; f = q.pollNow()) p.accept(f, f.receivedAt());
        assertEquals(List.of("session-up", "session-down", "session-up"), sink.summary().stream().filter(s -> s.startsWith("session")).toList());
        assertEquals(1L, run.toMap(List.of()).get("connectionsLost"));
    }
}
