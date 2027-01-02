package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.protobuf.SparkplugBProto.Payload;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Muninn's session contract (docs/contracts/upstream/q-wire-session.md, SB13, SB18 to SB20) and the substitute time of Q-wire v3 (W28) on
 *  the bridge's side. The payloads are built here from the contract text. */
class QWireSessionTest {
    static final String S1 = "0f8fad5b-d9cb-469f-a165-70867728950e", S2 = "7c9e6679-7425-40de-944b-e07fc1f90ae7";
    static final int STRING = PropertyDataType.String.toIntValue(), INT64 = PropertyDataType.Int64.toIntValue();

    interface Edit { void on(Payload.Builder p); }
    static Frame edit(Frame f, Edit e) {
        try { Payload.Builder b = Payload.parseFrom(f.payload()).toBuilder(); e.on(b); return new Frame(f.topic(), b.build().toByteArray(), f.receivedAt()); }
        catch (Exception x) { throw new IllegalStateException(x); }
    }
    static Payload.PropertyValue str(String v) { return Payload.PropertyValue.newBuilder().setType(STRING).setStringValue(v).build(); }
    static Payload.PropertyValue num(long v) { return Payload.PropertyValue.newBuilder().setType(INT64).setLongValue(v).build(); }
    static void add(Payload.Builder p, int metric, String key, Payload.PropertyValue v) { p.getMetricsBuilder(metric).getPropertiesBuilder().addKeys(key).addValues(v); }
    static Frame born(Frame f, String stream, long seq) { return edit(f, p -> { add(p, 0, "birth_stream", str(stream)); add(p, 0, "birth_seq", num(seq)); }); }
    static Frame born(Frame f, long seq) { return born(f, S1, seq); }

    /** Muninn's DDEATH (SB11): the first member, null, and no reading. */
    static Frame ddeath(String device, long seq, long ts) {
        Payload p = Payload.newBuilder().setTimestamp(ts).setSeq(seq).addMetrics(Payload.Metric.newBuilder().setName("VisitPresent")
            .setTimestamp(ts).setDatatype(11).setIsNull(true)).build();
        return new Frame(topic("DDEATH", E, device), p.toByteArray(), ts + 7);
    }

    static List<Emitted> feed(BridgeCore core, List<Frame> frames) { List<Emitted> l = new ArrayList<>(); for (Frame f : frames) l.addAll(core.accept(f)); return l; }
    static List<Emitted> feed(List<Frame> frames) { return feed(new BridgeCore(Map.of()), frames); }
    static List<String> events(List<Emitted> l) {
        return l.stream().filter(Emitted.SessionEvent.class::isInstance).map(Emitted.SessionEvent.class::cast)
            .map(s -> ev(s.kind(), s.device(), s.birthPublishTs(), s.bdSeq(), s.atSeq())).toList();
    }
    static List<Emitted.SessionEvent> kind(List<Emitted> l, String kind) {
        return l.stream().filter(Emitted.SessionEvent.class::isInstance).map(Emitted.SessionEvent.class::cast).filter(s -> s.kind().equals(kind)).toList();
    }
    static List<Long> seqs(List<Emitted> l) { return l.stream().filter(Emitted.ProcessMessage.class::isInstance).map(x -> ((Emitted.ProcessMessage) x).seq()).toList(); }
    static List<String> reasons(List<Emitted> l) { return l.stream().filter(Emitted.DeadLetter.class::isInstance).map(x -> ((Emitted.DeadLetter) x).reason()).toList(); }

    // --- SB19: the death of a device ---

    @Test
    void aDeviceDeathEndsTheDeviceAtItsTimeAndIsNoReading() {
        List<Emitted> out = feed(cat(session(0, B1, 3), f(ddeath(D, 4, B1 + 20_000))));
        assertEquals(List.of(up(D, B1, 0, 1), ev("session-down", D, B1, 0, 4L)), events(out));
        Map<String, Object> down = kind(out, "session-down").get(0).payload();
        assertEquals(B1 + 20_000, down.get("from"));
        assertTrue(down.containsKey("to") && down.get("to") == null);
        assertEquals(List.of(2L, 3L), seqs(out));
        assertEquals(List.of(), reasons(out));
    }

    @Test
    void dataAfterTheDeathIsRefusedUntilTheNextBirthAndStillCountsInTheSequence() {
        List<Emitted> next = feed(cat(session(0, B1, 3), f(ddeath(D, 4, B1 + 20_000), ddata(E, D, 5, B1 + 21_000)), session(1, B2, 2)));
        assertEquals(List.of(2L, 3L, 2L), seqs(next));
        assertEquals(List.of("device-dead"), reasons(next));
        assertEquals(0, kind(next, "seq-gap").size());
    }

    @Test
    void anotherDeviceOfTheEdgeGoesOn() {
        List<Emitted> out = feed(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000), ddeath(D, 3, B1 + 2000),
            ddata(E, D2, 4, B1 + 3000), ndeath(E, 0, B1 + 4000)));
        assertEquals(List.of(up(D, B1, 0, 1), up(D2, B1, 0, 2), ev("session-down", D, B1, 0, 3L), ev("session-down", D2, B1, 0, 4L)), events(out));
        assertEquals(List.of(4L), seqs(out));
    }

    @Test
    void aDeathWithASeqStillMissingEndsTheDeviceAtOnceAndTheLateDataIsKept() {
        List<Emitted> out = feed(cat(session(0, B1, 2), f(ddeath(D, 4, B1 + 20_000), ddata(E, D, 3, B1 + 3000), ddata(E, D, 5, B1 + 25_000))));
        assertEquals(List.of(up(D, B1, 0, 1), ev("seq-gap", D, B1, 0, 4L), ev("session-down", D, B1, 0, 4L)), events(out));
        assertEquals(Map.of("from", B1 + 2000, "to", B1 + 20_000, "missing", 1L), kind(out, "seq-gap").get(0).payload());
        assertEquals(List.of(2L, 3L), seqs(out), "seq 3 is a record of the ended session");
        assertEquals(List.of("device-dead"), reasons(out));
    }

    @Test
    void aGapBeforeTheDeathStaysOpenForTheOtherDeviceUntilAnObservedTime() {
        List<Emitted> out = feed(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000), ddeath(D, 4, B1 + 9000), ddata(E, D2, 5, B1 + 5000)));
        List<Emitted.SessionEvent> gaps = kind(out, "seq-gap");
        assertEquals(List.of(D, D2), gaps.stream().map(Emitted.SessionEvent::device).toList());
        assertEquals(List.of(B1 + 9000, B1 + 5000), gaps.stream().map(g -> g.payload().get("to")).toList());
    }

    @Test
    void aDeathNamesADeviceWhoseBirthWasLost() {
        List<Emitted> out = feed(f(nbirth(E, 0, B1), ddeath(D, 2, B1 + 2000)));
        assertEquals(List.of(up(D, B1, 0, 2), ev("seq-gap", D, B1, 0, 2L), ev("session-down", D, B1, 0, 2L)), events(out).stream().sorted((a, b) -> Boolean.compare(b.startsWith("session-up"), a.startsWith("session-up"))).toList());
    }

    @Test
    void aSecondDeathAndTheDeathOfTheEdgeOpenNothingMore() {
        List<Emitted> out = feed(cat(session(0, B1, 2), f(ddeath(D, 3, B1 + 3000), ddeath(D, 4, B1 + 4000), ndeath(E, 0, B1 + 5000))));
        assertEquals(1, kind(out, "session-down").size());
        assertEquals(List.of("repeat-death", "no-device"), reasons(out));
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, cat(session(0, B1, 2), f(ddeath(D, 3, B1 + 3000))));
        assertEquals(List.of(), core.connectionLost());
    }

    @Test
    void aDeathWithoutACoveringBirthOrWithoutItsFieldsEndsNothing() {
        assertEquals(List.of("birthless"), reasons(feed(f(ddeath(D, 3, B1)))));
        assertEquals(List.of("malformed"), reasons(feed(cat(session(0, B1, 2), f(edit(ddeath(D, 3, B1), Payload.Builder::clearTimestamp))))));
    }

    @Test
    void aDeathOvertakenByTheNextBirthDoesNotEndTheNewSession() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 1), born(dbirth(E, D, 1, B1 + 1000), 1), born(nbirth(E, 0, B2), 2), born(ddeath(D, 2, B2 - 10), 1),
            born(dbirth(E, D, 1, B2 + 1000), 2), born(ddata(E, D, 2, B2 + 2000), 2)));
        assertEquals(List.of(up(D, B1, 0, 1), ev("session-down", D, B1, 0, 1L), up(D, B2, 0, 1)), events(out));
        assertEquals(B1 + 1000, kind(out, "session-down").get(0).payload().get("from"), "the birth alone already ended it, at the last observation");
        assertEquals(List.of(2L), seqs(out));
        assertEquals(List.of("repeat-death"), reasons(out));
    }

    @Test
    void aDeathOvertakenByARequestedBirthOrANewConnectionIsWrittenForItsOwnSession() {
        List<Frame> first = f(born(nbirth(E, 0, B1), 1), born(dbirth(E, D, 1, B1 + 1000), 1), born(ddata(E, D, 2, B1 + 2000), 1));
        List<Frame> after = f(born(dbirth(E, D, 1, B2 + 1000), 2), born(ddeath(D, 3, B1 + 9000), 1), born(ddata(E, D, 2, B2 + 2000), 2));
        List<Emitted> requested = feed(cat(first, f(ncmdRebirth(E, B2), born(nbirth(E, 0, B2), 2)), after)), connection = feed(cat(first, f(born(nbirth(E, 1, B2), 2)), after));
        assertEquals(List.of(down(D, B1, 3, B1 + 9000)), downs(requested));
        assertEquals(List.of(down(D, B1, 2, B1 + 2000), down(D, B1, 3, B1 + 9000)), downs(connection), "the birth of another connection ended it first, at the last observation");
        for (List<Emitted> out : List.of(requested, connection)) {
            assertEquals(0, kind(out, "seq-gap").size());
            assertEquals(List.of(2L, 2L), seqs(out));
            assertEquals(List.of(), reasons(out));
        }
    }

    @Test
    void aDeathOfTheStreamBeforeDoesNotEndTheNewStream() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 9), born(dbirth(E, D, 1, B1 + 1000), 9), born(nbirth(E, 1, B2), S2, 1), born(dbirth(E, D, 1, B2 + 1000), S2, 1),
            born(ddeath(D, 2, B1 + 9000), 9), born(ddata(E, D, 2, B2 + 2000), S2, 1)));
        assertEquals(List.of(up(D, B1, 0, 1), ev("session-down", D, B1, 0, 1L), up(D, B2, 1, 1), ev("session-down", D, B1, 0, 2L)), events(out));
        assertEquals(List.of(2L), seqs(out));
    }

    @Test
    void aNodeBirthAloneDoesNotBringADeadDeviceBack() {
        List<Frame> l = new ArrayList<>(f(born(nbirth(E, 0, B1), 1), born(dbirth(E, D, 1, B1 + 1000), 1), born(ddeath(D, 3, B1 + 3000), 1), born(nbirth(E, 0, B2), 2),
            born(ddata(E, D, 2, B1 + 2000), 1), born(dbirth(E, D, 1, B1 + 1000), 1), ddata(E, D, 1, B2 + 500)));
        List<Emitted> out = feed(l);
        assertEquals(1, kind(out, "session-up").size());
        Emitted.ProcessMessage m = message(out);
        assertEquals(List.of(2L), seqs(out), "the late data");
        assertEquals(B1, m.birthPublishTs(), "a record of the session it was sent in");
        assertEquals(List.of("earlier-birth", "device-dead"), reasons(out));
        l.remove(l.size() - 1);
        l.add(born(ddata(E, D, 2, B2 + 2000), 2));   // its DBIRTH was lost, and the number proves the birth
        List<Emitted> back = feed(l);
        assertEquals(List.of(B1, B2), kind(back, "session-up").stream().map(Emitted.SessionEvent::birthPublishTs).toList());
        assertEquals(List.of(2L, 2L), seqs(back));
    }

    @Test
    void dataFromBeforeTheDeathBelongsToItsSessionAlsoAfterTheDeviceIsBack() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddeath(D, 3, B1 + 3000), 7), born(nbirth(E, 0, B2), 8),
            born(dbirth(E, D, 1, B2 + 1000), 8), born(ddata(E, D, 2, B1 + 2000), 7), born(ddata(E, D, 2, B2 + 2000), 8)));
        List<Emitted.ProcessMessage> m = out.stream().filter(Emitted.ProcessMessage.class::isInstance).map(Emitted.ProcessMessage.class::cast).toList();
        assertEquals(List.of(B1, B2), m.stream().map(Emitted.ProcessMessage::birthPublishTs).toList());
        assertEquals(1, kind(out, "seq-gap").size(), "only the one of birth 7");
        assertEquals(List.of(), reasons(out));
    }

    // --- the seq of the edge around a death ---

    @Test
    void lateDataWithSeqZeroIsNoLostBirth() {
        List<Frame> l = new ArrayList<>(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000)));
        for (int s = 3; s < 256; s++) l.add(ddata(E, D, s, B1 + 1000L * s));
        l.addAll(f(ddeath(D, 1, B1 + 300_000), ddata(E, D, 0, B1 + 256_000), ddata(E, D2, 2, B1 + 301_000)));
        List<Emitted> out = feed(l);
        assertEquals(List.of(), reasons(out));
        assertEquals(255, seqs(out).size());
    }

    @ParameterizedTest @ValueSource(longs = {256, 258, 1L << 40})
    void aSeqOutsideItsRangeIsMalformedAndChangesNothing(long seq) {
        List<Emitted> out = feed(cat(session(0, B1, 2), f(ddata(E, D, seq, B1 + 2500), ddeath(D, seq, B1 + 2500), dbirth(E, D2, seq, B1 + 2500), ddata(E, D, 3, B1 + 3000))));
        assertEquals(List.of("malformed", "malformed", "malformed"), reasons(out));
        assertEquals(List.of(2L, 3L), seqs(out));
        assertEquals(List.of(up(D, B1, 0, 1)), events(out));
        assertEquals(List.of("malformed", "birthless"), reasons(feed(f(edit(nbirth(E, 0, B1), p -> p.setSeq(seq)), ddata(E, D, 1, B1)))));
    }

    // --- a birth whose DDEATH was lost ---

    @Test
    void aBirthOfMuninnsOwnEndsWhatNoDeathEnded() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 1), born(dbirth(E, D, 1, B1 + 1000), 1), born(ddata(E, D, 2, B1 + 2000), 1),
            born(nbirth(E, 0, B2), 2), born(dbirth(E, D, 1, B2 + 1000), 2), ndeath(E, 0, B2 + 5000)));
        assertEquals(List.of(up(D, B1, 0, 1), ev("session-down", D, B1, 0, 2L), up(D, B2, 0, 1), ev("session-down", D, B2, 0, 1L)), events(out));
        assertEquals(B1 + 2000, kind(out, "session-down").get(0).payload().get("from"));
    }

    @Test
    void aRequestedBirthClosesTheGapsOfTheOneBefore() {
        List<Emitted> out = feed(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000), ddeath(D, 4, B1 + 4000), ncmdRebirth(E, B2), nbirth(E, 0, B2)));
        List<Emitted.SessionEvent> gaps = kind(out, "seq-gap");
        assertEquals(List.of(D, D2), gaps.stream().map(Emitted.SessionEvent::device).toList());
        assertEquals(List.of(B1 + 4000, B2), gaps.stream().map(g -> g.payload().get("to")).toList());
        assertEquals(List.of(B1, B1), gaps.stream().map(Emitted.SessionEvent::birthPublishTs).toList());
    }

    // --- SB20: a birth of Muninn's own ---

    @Test
    void aBirthWithALargerNumberIsARebirthWithoutAnNcmd() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 1), born(dbirth(E, D, 1, B1 + 1000), 1), born(ddeath(D, 2, B1 + 20_000), 1),
            born(nbirth(E, 0, B2), 2), born(dbirth(E, D, 1, B2 + 1000), 2), born(ddata(E, D, 2, B2 + 2000), 2), ndeath(E, 0, B1 - 5)));
        assertEquals(List.of(up(D, B1, 0, 1), ev("session-down", D, B1, 0, 2L), up(D, B2, 0, 1), ev("session-down", D, B2, 0, 2L)), events(out));
        assertEquals(false, kind(out, "session-up").get(1).payload().get("rebirth"));
        assertEquals(List.of(), reasons(out));
    }

    static Stream<Frame> notLater() {
        Frame b = nbirth(E, 0, B2);
        return Stream.of(b, born(b, 5), born(b, S2, 6), born(b, S1.toUpperCase(), 6), born(b, 0),
            edit(b, p -> add(p, 0, "birth_seq", num(6))),
            edit(b, p -> { add(p, 0, "birth_stream", str(S1)); add(p, 0, "birth_seq", num(6).toBuilder().setType(8).build()); }),
            edit(b, p -> { add(p, 0, "birth_stream", str(S1)); add(p, 0, "birth_seq", num(6).toBuilder().setIsNull(true).build()); }),
            edit(born(b, 6), p -> add(p, 0, "birth_seq", num(6))),
            edit(born(b, 6), p -> add(p, 1, "birth_seq", num(6))),
            edit(b, p -> { add(p, 1, "birth_stream", str(S1)); add(p, 1, "birth_seq", num(6)); }));
    }

    @ParameterizedTest @MethodSource("notLater")
    void anyOtherRepeatedBdSeqKeepsItsRule(Frame second) {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 5), born(dbirth(E, D, 1, B1 + 1000), 5), second));
        assertEquals(List.of(up(D, B1, 0, 1), ev("session-ambiguous", D, B1, 0, 1L)), events(out));
    }

    @Test
    void theNumberChangesNothingElse() {
        List<Frame> plain = cat(session(0, B1, 3), f(ndeath(E, 0, B1 + 3500)));
        List<Frame> with = plain.stream().map(x -> x.topic().contains("NDEATH") ? x : born(x, 1)).toList();
        assertEquals(feed(plain).toString(), feed(with).toString());
        Frame sample = device("DDATA", E, D, 2, B1 + 2000, QWireSampleNumberTest.numbered(B1 + 2000, S2, 1L, null));
        assertEquals(feed(cat(session(0, B1, 1), f(sample))).toString(), feed(cat(session(0, B1, 1), f(born(sample, 1)))).toString());
    }

    @Test
    void aBirthOvertakenByTheDataOfItsDeviceIsNoLostNodeBirth() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 1), born(ddata(E, D, 2, B1 + 2000), 1), born(dbirth(E, D, 1, B1 + 1000), 1), born(ddata(E, D, 3, B1 + 3000), 1)));
        assertEquals(List.of(2L, 3L), seqs(out));
        assertEquals(List.of(), reasons(out));
        assertEquals(1, kind(out, "seq-gap").size());
    }

    @Test void theEndABirthWritesIsNotAfterThatBirthWhenTheSourceClockIsAhead() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddata(E, D, 2, B2 + 800), 7), born(nbirth(E, 0, B2), 8)));
        assertEquals(B2, kind(out, "session-down").get(0).payload().get("from"));
    }

    @Test void aBirthOfAnUnseenEarlierNumberBringsNothingBack() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddeath(D, 2, B1 + 2000), 7), born(nbirth(E, 0, B2), 9),
            born(dbirth(E, D, 1, B1 + 9000), 8), ddata(E, D, 1, B2 + 1000)));
        assertEquals(List.of("earlier-birth", "device-dead"), reasons(out));
        assertEquals(List.of(), seqs(out));
    }

    @Test
    void lateDataWithoutANumberIsStillARecordOfANumberedSession() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 100), 7), born(ddeath(D, 3, B1 + 300), 7), ddata(E, D, 2, B1 + 200)));
        assertEquals(List.of(2L), seqs(out));
        assertEquals(List.of(), reasons(out));
    }

    @Test
    void aBrokenMarkIsCountedInARefusedMessageToo() {
        BridgeCore core = new BridgeCore(Map.of());
        Frame bad = edit(ddata(E, D, 2, B1 + 2000), p -> add(p, 0, "timestamp_origin", str("unknown")));
        feed(core, f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), edit(bad, p -> p.setSeq(256)), edit(bad, p -> p.getMetricsBuilder(1).clearName().setAlias(5))));
        assertEquals(2, core.brokenTimestampOrigins());
    }

    // --- SB24: which birth a message belongs to ---

    static List<Emitted> then(List<Frame> before, Frame... frames) {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, before);
        return feed(core, List.of(frames));
    }
    static Frame ndata(String edge, long seq, long ts) { Frame f = ddata(edge, D, seq, ts); return new Frame(topic("NDATA", edge), f.payload(), f.receivedAt()); }
    static Frame at(Frame f, long publish) { return edit(f, p -> p.setTimestamp(publish)); }
    static List<Object> gaps(List<Emitted> l) {
        return l.stream().filter(Emitted.SessionEvent.class::isInstance).map(Emitted.SessionEvent.class::cast).filter(s -> s.kind().equals("seq-gap"))
            .map(s -> (Object) List.of(s.device(), s.birthPublishTs(), s.atSeq(), s.payload().get("from"), s.payload().get("to"), s.payload().get("missing"))).toList();
    }
    static Object down(String device, long birth, long atSeq, long from) { return List.of(device, birth, atSeq, from); }
    static List<Object> downs(List<Emitted> l) {
        return kind(l, "session-down").stream().map(s -> (Object) List.of(s.device(), s.birthPublishTs(), s.atSeq(), s.payload().get("from"))).toList();
    }
    /** Birth 7 with the two devices, seq 1 and 2. */
    static List<Frame> seven() { return f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(dbirth(E, D2, 2, B1 + 1000), 7)); }
    static List<Frame> eight() { return f(born(nbirth(E, 0, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8), born(dbirth(E, D2, 2, B2 + 1000), 8)); }

    @Test
    void anEarlierBirthChangesNothingOfTheCurrentOne() {
        List<Frame> now = cat(seven(), f(ncmdRebirth(E, B2)), eight());
        List<Frame> late = f(born(nbirth(E, 0, B1), 7), born(nbirth(E, 0, B1 - 9), 6), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddata(E, D, 0, B1 + 9000), 7),
            born(ddata(E, D, 3, B1 + 90_000_000), 7), born(ndata(E, 4, B1 + 9000), 7), born(ddeath(D, 9, B1 + 9000), 7), born(ddeath(D, 9, B1 + 9000), 6));
        List<Frame> after = f(born(ddata(E, D, 3, B2 + 3000), 8), born(ddeath(D2, 4, B2 + 4000), 8), ndeath(E, 0, B2 + 9000));
        for (Frame x : late) {
            BridgeCore with = new BridgeCore(Map.of()), without = new BridgeCore(Map.of());
            feed(with, cat(now, List.of(x)));
            feed(without, now);
            assertEquals(feed(without, after).toString(), feed(with, after).toString(), x.topic());
        }
    }

    @Test
    void theRecordOfTheBirthBeforeGoesToItsOwnSessionAndDefinition() {
        List<Emitted> out = then(cat(seven(), f(ncmdRebirth(E, B2)), eight()), born(ddata(E, D, 3, B1 + 3000), 7), born(ddata(E, D, 3, B2 + 3000), 8));
        assertEquals(List.of(B1, B2), out.stream().map(x -> ((Emitted.ProcessMessage) x).birthPublishTs()).toList());
    }

    @Test
    void whatThreeBirthsOvertookAndDevicesNotSeenStayOnTheDeadLetter() {
        List<Frame> ten = f(born(nbirth(E, 0, B2 + 50_000), 9), born(nbirth(E, 0, B2 + 60_000), 10));
        List<Emitted> out = then(cat(seven(), eight(), ten), born(ddata(E, D, 3, B1 + 3000), 7), born(ddeath(D, 4, B1 + 4000), 7), born(dbirth(E, D, 1, B1 + 1000), 7));
        assertEquals(List.of("earlier-birth", "earlier-birth", "earlier-birth"), reasons(out));
        assertEquals(3, out.size());
        List<Emitted> unknown = then(cat(f(born(nbirth(E, 0, B1), 7)), eight()), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddata(E, D, 2, B1 + 2000), 7), born(ddeath(D, 3, B1 + 3000), 7));
        assertEquals(List.of("earlier-birth", "earlier-birth", "earlier-birth"), reasons(unknown));
        assertEquals(3, unknown.size());
    }

    @Test
    void theFirstStreamStaysEarlierUntilASecondBirthOfTheNewOne() {
        // Codex, S1: A:9, A:10, A:11, B:1, then the death of A:9
        List<Emitted> out = then(f(born(nbirth(E, 0, B1 - 5000), 9), born(dbirth(E, D, 1, B1 - 4000), 9), born(nbirth(E, 0, B1), 10), born(dbirth(E, D, 1, B1 + 1000), 10), born(nbirth(E, 0, B1 + 5000), 11), born(dbirth(E, D, 1, B1 + 6000), 11),
            born(nbirth(E, 1, B2), S2, 1), born(dbirth(E, D, 1, B2 + 1000), S2, 1)), born(ddeath(D, 2, B1 - 3000), 9), born(ddata(E, D, 2, B2 + 2000), S2, 1));
        assertEquals(List.of("earlier-birth"), reasons(out));
        assertEquals(List.of(2L), seqs(out));
    }

    // --- the death of a device in a birth that is over ---

    @Test
    void theDeathOfTheBirthBeforeEndsThatBirthOnly() {
        List<Frame> before = cat(seven(), f(ncmdRebirth(E, B2)), eight());
        List<Emitted> out = then(before, born(ddeath(D, 3, B1 + 3000), 7), born(ddata(E, D, 3, B2 + 3000), 8), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(down(D, B1, 3, B1 + 3000), down(D, B2, 3, B2 + 3000), down(D2, B2, 2, B2 + 3000)), downs(out));
        assertEquals(List.of(), gaps(out));
        // messages before the death are missing: the time up to it is a gap, for the other device of that birth too
        assertEquals(List.of(List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 2L), List.of(D2, B1, 5L, B1 + 1000, B1 + 5000, 2L)), gaps(then(before, born(ddeath(D, 5, B1 + 5000), 7))));
        assertEquals(List.of("repeat-death"), reasons(then(before, born(ddeath(D, 3, B1 + 3000), 7), born(ddeath(D, 3, B1 + 3000), 7))));
    }

    @Test
    void theEndThatABirthWroteCoversALaterDeathAndNotAnEarlierOne() {
        List<Frame> before = cat(seven(), f(born(ddata(E, D, 3, B1 + 3000), 7)), eight());   // no request: birth 8 ended both devices
        assertEquals(List.of("repeat-death"), reasons(then(before, born(ddeath(D, 4, B1 + 4000), 7))));
        List<Emitted> earlier = then(before, born(ddeath(D, 4, B1 + 2500), 7));
        assertEquals(List.of(down(D, B1, 4, B1 + 2500)), downs(earlier));
        // the same atSeq would be one identity with two contents: the time between is a gap instead
        List<Emitted> same = then(before, born(ddeath(D, 3, B1 + 2500), 7));
        assertEquals(List.of(), downs(same));
        assertTrue(gaps(same).contains(List.of(D, B1, 3L, B1 + 2500, B1 + 3000, 1L)), gaps(same).toString());
    }

    @Test
    void aDeviceThatDiedAndWasNotUpSinceIsNotEndedAgainWithTheConnection() {
        List<Frame> before = cat(seven(), f(ncmdRebirth(E, B2), born(nbirth(E, 0, B2), 8)));
        List<Emitted> out = then(before, born(ddeath(D, 3, B1 + 3000), 7), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(down(D, B1, 3, B1 + 3000), down(D2, B1, 2, B1 + 1000)), downs(out));
    }

    @Test
    void messagesOfTheLatestBirthStillCountAfterItsNodeDeath() {
        List<Emitted> out = then(cat(seven(), f(ndeath(E, 0, B1 + 9000))), born(ddata(E, D, 3, B1 + 3000), 7), born(ddeath(D, 4, B1 + 500), 7), born(ddata(E, D, 5, B1 + 5000), 7),
            born(dbirth(E, D, 1, B1 + 1000), 7));
        assertEquals(List.of(3L), seqs(out));
        assertEquals(List.of(down(D, B1, 4, B1 + 500)), downs(out));
        assertEquals(List.of("device-dead", "earlier-birth"), reasons(out));
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, seven());
        core.connectionLost();
        assertEquals(List.of("birthless"), reasons(feed(core, f(born(ddata(E, D, 3, B1 + 3000), 7)))), "after a loss of the broker the rule stays");
    }

    // --- a birth whose NBIRTH has not arrived ---

    @Test
    void aMessageOfABirthNotSeenYetIsNoRecordOfTheCurrentOne() {
        for (Frame x : f(born(dbirth(E, D, 1, B2 + 1000), 9), born(ddata(E, D, 3, B2 + 2000), 9), born(ndata(E, 3, B2 + 2000), 9), born(ddeath(D, 3, B2 + 2000), 9))) {
            List<Emitted> out = then(seven(), x, born(nbirth(E, 0, B2 - 5), 8), born(dbirth(E, D, 1, B2 + 1), 8), born(ddata(E, D, 2, B2 + 2), 8));
            assertEquals(List.of("missing-birth", "earlier-birth", "missing-birth", "missing-birth"), reasons(out), x.topic());
            assertEquals(4, out.size());
            assertEquals(1, kind(then(cat(seven(), List.of(x)), born(nbirth(E, 1, B2 + 9000), 10), born(dbirth(E, D, 1, B2 + 9001), 10)), "session-up").size());
        }
    }

    @Test
    void aMissedBirthLosesNoEvidenceOfTheOneBefore() {
        // Fable, S3: the death of D under 7 is lost, and data of 8 overtakes its NBIRTH. A gap of 7 is open as well.
        List<Frame> before = cat(seven(), f(born(marked(ddata(E, D2, 4, B1 + 4000), 0, 1), 7), born(ddata(E, D, 2, B2 + 2000), 8)));
        List<Emitted> out = then(before, born(ddata(E, D, 5, B1 + 5000), 7), born(ddeath(D2, 6, B1 + 6000), 7), born(nbirth(E, 0, B2), 8), born(ddata(E, D, 3, B2 + 3000), 8));
        assertEquals(List.of(down(D2, B1, 6, B1 + 6000), down(D, B1, 1, B1 + 1000)), downs(out));
        assertEquals(List.of(5L, 3L), seqs(out), "the late record of 7, then the data of 8, which proves that the device is back");
        assertTrue(gaps(out).contains(List.of(D, B1, 4L, B1 + 1000, B2, 1L)), gaps(out).toString());
        assertEquals(List.of(), reasons(out));
    }

    /** Under 7 a message of D2 is lost and nothing with a time closes the gap; then data of 8 overtakes its NBIRTH. */
    static List<Frame> openGapThenAMissedBirth() {
        return cat(seven(), f(born(marked(ddata(E, D2, 4, B1 + 4000), 0, 1), 7), born(dbirth(E, D2, 1, B2 + 1000), 8)));
    }

    @Test
    void aDeathInAMissedBirthWritesTheOpenGapsOfItsDevice() {
        // Codex and Fable, S11: an NDEATH ends the connection next, and a gap that is not written by then is gone.
        List<Emitted> out = then(openGapThenAMissedBirth(), born(ddeath(D, 5, B1 + 5000), 7));
        assertEquals(List.of(List.of(D, B1, 4L, B1 + 1000, B1 + 5000, 1L), List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 0L)), gaps(out), "of D only: D2 has not ended");
        assertEquals(List.of(down(D, B1, 5, B1 + 5000)), downs(out));
        List<Emitted> dead = then(cat(openGapThenAMissedBirth(), f(born(ddeath(D, 5, B1 + 5000), 7))), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(D2), kind(dead, "session-ambiguous").stream().map(Emitted.SessionEvent::device).toList());
    }

    @Test
    void aNodeDeathWithAnUnknownBoundaryWritesTheOpenGaps() {
        // Fable, S14: the connection ends here, so no later message can write them. Without a number too, as Muninn sends today.
        List<Frame> numbered = openGapThenAMissedBirth();
        List<Frame> plain = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000), ddata(E, D, 3, B1 + 9000),
            marked(ddata(E, D2, 5, B1 + 4000), 0, 1), ddata(E, D2, 0, B2 + 1));
        for (List<Frame> before : List.of(numbered, plain)) {
            List<Emitted> out = then(before, ndeath(E, 0, B2 + 9000));
            List<Emitted.SessionEvent> open = kind(out, "seq-gap").stream().filter(g -> !g.payload().get("missing").equals(0L)).toList(), unknown = kind(out, "session-ambiguous");
            assertEquals(List.of(D, D2), open.stream().map(Emitted.SessionEvent::device).toList());
            assertFalse(unknown.isEmpty());
            for (Emitted.SessionEvent g : open) assertEquals(unknown.get(0).payload().get("detectedEventTime"), g.payload().get("to"));
            assertEquals(List.of(), gaps(then(cat(before, f(ndeath(E, 0, B2 + 9000))), nbirth(E, 1, B2 + 20_000))), "once");
        }
    }

    @Test
    void anOpenGapOfASlowSourceClockIsWrittenToo() {
        // Codex, F2-5: the source clock of D2 is behind, so its gap covers the time up to the one of D
        List<Frame> before = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000), ddata(E, D, 3, B1 + 9000), ddata(E, D2, 4, B1 + 1000),
            marked(ddata(E, D2, 6, B1 + 4000), 0, 1), ddata(E, D2, 0, B2 + 1));
        List<Emitted> out = then(before, ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(List.of(D, B1, 6L, B1 + 1000, B1 + 9000, 1L), List.of(D2, B1, 6L, B1 + 1000, B1 + 9000, 1L),
            List.of(D, B1, 3L, B1 + 9000, B1 + 9000, 0L), List.of(D2, B1, 6L, B1 + 1000, B1 + 9000, 0L)), gaps(out), "the last two from the signal on");
    }

    @Test
    void theNextBirthDoesNotWriteThatGapAgain() {
        List<Emitted> out = then(cat(openGapThenAMissedBirth(), f(born(ddeath(D, 5, B1 + 5000), 7))), born(nbirth(E, 0, B2), 8));
        assertEquals(List.of(List.of(D2, B1, 4L, B1 + 1000, B2, 1L), List.of(D2, B1, 4L, B1 + 1000, B1 + 1000, 0L)), gaps(out));
    }

    @Test
    void aDeathOfTheBirthBeforeClosesNoGapOfTheLatest() {
        List<Frame> before = cat(seven(), f(ncmdRebirth(E, B2)), eight(), f(born(marked(ddata(E, D2, 4, B2 + 4000), 0, 1), 8)));
        List<Emitted> out = then(before, born(ddeath(D, 3, B1 + 5000), 7));
        assertEquals(List.of(), gaps(out));
        assertEquals(List.of(down(D, B1, 3, B1 + 5000)), downs(out));
    }

    @Test
    void aDeathBeforeItsOwnNodeBirthEndsTheDeviceInThatBirth() {
        // Codex, S3 and S17: the death of 8 overtakes the NBIRTH, the DBIRTH and the data of 8
        List<Emitted> out = then(cat(seven(), f(born(ddeath(D, 3, B2 + 3000), 8))), born(nbirth(E, 0, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8), born(ddata(E, D, 2, B2 + 2000), 8),
            born(ddata(E, D, 4, B2 + 4000), 8), born(nbirth(E, 0, B2 + 9000), 9), born(dbirth(E, D, 1, B2 + 9001), 9), born(ddata(E, D, 2, B2 + 9002), 9));
        assertEquals(List.of(down(D, B1, 1, B1 + 1000), down(D2, B1, 2, B1 + 1000), down(D, B2, 3, B2 + 3000)), downs(out).subList(0, 3));
        assertEquals(List.of(2L, 2L), seqs(out), "sent before the death, and the one of birth 9");
        assertEquals(List.of("device-dead", "device-dead"), reasons(out));
    }

    @Test
    void aDeathOfAMissedBirthThatIsReplacedKeepsTheDeviceWaitingOnly() {
        List<Emitted> out = then(cat(seven(), f(born(ddeath(D, 3, B2 + 3000), 8), born(ddata(E, D2, 1, B2 + 9000), 9), born(nbirth(E, 0, B2 + 8000), 9))), ddata(E, D, 2, B2 + 9000),
            born(dbirth(E, D, 1, B2 + 8001), 9), ddata(E, D, 3, B2 + 9001));
        assertEquals(List.of("device-dead"), reasons(out));
        assertEquals(List.of(3L), seqs(out));
    }

    // --- the seq around a death ---

    @ParameterizedTest @CsvSource({"4,3,5", "255,254,0", "0,255,1"})
    void onlyTheSeqSaysWhatWasSentBeforeTheDeath(int death, int before, int after) {
        List<Frame> l = new ArrayList<>(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 1000)));
        for (int s = 3; s < (death == 0 ? 255 : before); s++) l.add(ddata(E, D2, s, B1 + 1000L * s));
        // the times say the opposite: the clock was set back
        List<Emitted> out = then(l, ddeath(D, death, B1 + 500_000), at(ddata(E, D, before, B1 + 900_000), B1 + 900_000), at(ddata(E, D, after, B1 + 1), B1 + 1));
        assertEquals(List.of((long) before), seqs(out));
        assertEquals(List.of("device-dead"), reasons(out));
        assertEquals(List.of(D), gaps(out).stream().map(g -> ((List<?>) g).get(0)).toList(), "the other device's gap waits for a time");
        assertEquals(1, downs(out).size());
    }

    @ParameterizedTest @ValueSource(ints = {0, 128})
    void aSeqThatCannotBeToldIsNoRecord(int distance) {
        assertEquals(List.of("device-dead"), reasons(then(cat(seven(), f(born(ddeath(D, 3, B1 + 3000), 7))), born(ddata(E, D, 3 + distance, B1 + 9000), 7))));
    }

    @Test
    void aDeathWritesTheOpenGapsOfItsDeviceWhateverItsOwnSeq() {
        for (int seq : new int[] {5, 7, 3}) {   // the next one, one ahead, and the one that was skipped
            List<Emitted> out = then(cat(seven(), f(marked(ddata(E, D2, 4, B1 + 4000), 0, 1))), ddeath(D, seq, B1 + 9000), ddata(E, D2, 8, B1 + 9500));
            assertTrue(gaps(out).contains(List.of(D, B1, 4L, B1 + 1000, B1 + 9000, 1L)), gaps(out).toString());
            assertTrue(gaps(out).contains(List.of(D2, B1, 4L, B1 + 1000, B1 + 9500, 1L)), "still open for the other device: " + gaps(out));
        }
    }

    @Test
    void aDeathThatTheSeqCannotPlaceIsAGapOfItsDevice() {
        // Codex, S11: 3 to 131 are lost, and nothing comes after the death
        assertEquals(List.of(List.of(D, B1, 132L, B1 + 1000, B1 + 9000, 129L)), gaps(then(seven(), ddeath(D, 132, B1 + 9000))));
        List<Emitted> overtaken = then(cat(seven(), f(ddata(E, D2, 4, B1 + 4000))), ddeath(D, 3, B1 + 3000), ddata(E, D2, 5, B1 + 5000));
        assertEquals(List.of(List.of(D, B1, 3L, B1 + 4000, B1 + 3000, 254L)), gaps(overtaken), "too large and on the safe side; the other device has none");
    }

    @Test
    void theSeqOfARefusedMessageNeverMovesBack() {
        List<Frame> dead = cat(seven(), f(ddeath(D, 3, B1 + 3000)));
        assertEquals(List.of(), gaps(then(dead, ddata(E, D, 4, B1 + 4000), ddata(E, D2, 5, B1 + 5000))));
        assertEquals(List.of(1L), gaps(then(dead, ddata(E, D, 5, B1 + 4000), ddata(E, D2, 6, B1 + 5000))).stream().map(g -> ((List<?>) g).get(5)).toList());
        assertEquals(List.of(), gaps(then(cat(dead, f(ddata(E, D2, 4, B1 + 4000))), ddeath(D, 3, B1 + 3000), ddata(E, D, 1, B1 + 1000), ddata(E, D2, 5, B1 + 5000))));
    }

    @Test
    void aLateBirthOfADeadDeviceDoesNotBringItBack() {
        List<Emitted> late = feed(f(nbirth(E, 0, B1), ddata(E, D, 2, B1 + 2000), ddeath(D, 3, B1 + 3000), dbirth(E, D, 1, B1 + 1000), ddata(E, D, 4, B1 + 4000)));
        assertEquals(List.of("device-dead", "device-dead"), reasons(late));
        assertEquals(1, kind(late, "session-up").size());
        List<Emitted> lost = then(cat(session(0, B1, 3), f(ddeath(D, 4, B1 + 4000))), dbirth(E, D, 5, B2 + 1000));
        assertEquals(List.of("missing-birth"), reasons(lost), "Muninn sends no DBIRTH without its NBIRTH (SB12)");
    }

    @Test
    void anEndedNumberIsNeverKeptForMoreThanTwoBirths() throws Exception {
        BridgeCore core = new BridgeCore(Map.of());
        long now = B1;
        for (int i = 1; i < 300; i++) feed(core, f(born(nbirth(E, 0, now), i), born(dbirth(E, D, 1, now += 100), i), born(ddeath(D, 2, now += 100), i), born(ddeath(D, 9, now += 100), i + 1)));
        java.lang.reflect.Field edges = BridgeCore.class.getDeclaredField("edges");
        edges.setAccessible(true);
        Object edge = ((Map<?, ?>) edges.get(core)).values().iterator().next();
        for (String name : List.of("earlier", "waiting", "awaitedDeaths")) {
            java.lang.reflect.Field x = edge.getClass().getDeclaredField(name);
            x.setAccessible(true);
            Object v = x.get(edge);
            assertTrue((v instanceof Map<?, ?> m ? m.size() : ((java.util.Collection<?>) v).size()) <= (name.equals("earlier") ? 2 : 1), name);
        }
    }

    // --- random histories ---

    private static final long[] SKEW = {-800, 0, 800};

    record Sent(Frame frame, String kind, String device, long birth, long seq, boolean first, long at) {}

    /** Muninn's messages of several births, two devices, with deaths, returns, requested births, reconnects and a change of stream. */
    static List<Sent> history(java.util.Random r) {
        List<Sent> l = new ArrayList<>();
        long now = B1, number = 1, bdSeq = 0, first = 1;
        String stream = S1;
        java.util.Set<String> down = new java.util.HashSet<>();
        long skew = SKEW[r.nextInt(3)];   // how far the source clock is ahead of Muninn's
        for (int b = 0, births = 2 + r.nextInt(4); b < births; b++) {
            if (b > 0) switch (r.nextInt(4)) {
                case 0 -> l.add(new Sent(ncmdRebirth(E, now), "NCMD", null, 0, 0, false, now));
                case 1 -> { if (r.nextBoolean()) l.add(new Sent(ndeath(E, bdSeq, now), "NDEATH", null, 0, 0, false, now)); bdSeq++; }
                case 2 -> { if (r.nextBoolean()) l.add(new Sent(ndeath(E, bdSeq, now), "NDEATH", null, 0, 0, false, now)); bdSeq++; stream = stream.equals(S1) ? S2 : S1; number += 50; }
                default -> { }
            }
            long birth = now, seq = 1;
            final String s = stream; final long n = ++number;
            l.add(new Sent(born(nbirth(E, bdSeq, birth), s, n), "NBIRTH", null, birth, 0, true, now));
            for (String d : List.of(D, D2)) {
                if (down.contains(d) && r.nextInt(3) == 0) continue;
                down.remove(d);
                now += 10;
                l.add(new Sent(born(device("DBIRTH", E, d, seq, now, scan(now + skew)), s, n), "DBIRTH", d, birth, seq++, false, now));
            }
            for (int i = 0, k = r.nextInt(r.nextInt(8) == 0 ? 400 : 12); i < k; i++) {
                String d = r.nextBoolean() ? D : D2;
                now += 1 + r.nextInt(100);
                if (r.nextInt(150) == 0) l.add(new Sent(null, "LOST", null, 0, 0, false, now));   // the bridge loses the broker
                if (down.contains(d)) continue;
                boolean dies = r.nextInt(k < 12 ? 8 : 200) == 0;
                l.add(new Sent(born(dies ? ddeath(d, seq, now) : device("DDATA", E, d, seq, now, scan(now + skew)), s, n), dies ? "DDEATH" : "DDATA", d, birth, seq, false, now));
                seq = (seq + 1) % 256;
                if (dies) down.add(d);
            }
            now += 10;
        }
        return l;
    }

    /** Lost and delayed messages, whatever the topic. A birth is never lost nor overtaken by its own messages: that is a missing birth. */
    static List<Sent> delivered(List<Sent> sent, java.util.Random r) {
        Map<Sent, Long> at = new java.util.IdentityHashMap<>();
        Map<Long, Long> births = new java.util.HashMap<>();
        boolean loss = r.nextBoolean();
        int delay = r.nextInt(8) == 0 ? 1 : 1 + r.nextInt(r.nextInt(4) == 0 ? 20_000 : 300);
        List<Sent> l = new ArrayList<>();
        long last = 0;
        for (Sent s : sent) {
            boolean ordered = !s.kind().startsWith("D");
            if (!ordered && loss && r.nextInt(6) == 0) continue;
            long when = s.at() + (ordered ? 0 : r.nextInt(delay));
            if (ordered) last = when = Math.max(when, last); else when = Math.max(when, births.get(s.birth()));
            if (s.kind().equals("NBIRTH")) births.put(s.birth(), when);
            at.put(s, when);
            l.add(s);
        }
        l.sort(java.util.Comparator.comparingLong(at::get));
        return l;
    }

    private static List<Emitted> run(List<Sent> l) {
        BridgeCore core = new BridgeCore(Map.of());
        List<Emitted> out = new ArrayList<>();
        for (Sent s : l) out.addAll(s.frame() == null ? core.connectionLost() : core.accept(s.frame()));
        return out;
    }
    private static String key(String device, long birth, long seq, long publish) { return device + "@" + birth + "#" + seq + "/" + publish; }

    private static Map<Long, String> streams(List<Sent> l) {
        Map<Long, String> stream = new HashMap<>();
        for (Sent s : l) if (s.birth() != 0) stream.put(s.birth(), new String(s.frame().payload(), java.nio.charset.StandardCharsets.ISO_8859_1).contains(S1) ? S1 : S2);
        return stream;
    }

    /** Two streams have no order, so only a record under another birth of its own stream is wrong for certain. */
    private static void noRecordOfAnotherBirth(int seed, List<Sent> sent, List<Emitted> out) {
        Map<Long, String> stream = streams(sent);
        Map<String, Long> birth = new HashMap<>();
        for (Sent s : sent) if (s.birth() != 0) birth.put(s.device() + "#" + s.seq() + "/" + s.at(), s.birth());
        for (Emitted x : out) if (x instanceof Emitted.ProcessMessage m) {
            long own = birth.get(m.device() + "#" + m.seq() + "/" + m.publishTs());
            assertTrue(own == m.birthPublishTs() || !stream.get(own).equals(stream.get(m.birthPublishTs())), "seed " + seed + ": of birth " + own + ": " + m);
        }
    }

    /** An end, and a death that may be one, names a seq its device took under the birth it names. Not judged when a message of another
     *  stream came: it counts as one of the latest birth. */
    private static void endsNameTheirBirth(int seed, List<Sent> l, List<Emitted> out) {
        if (new java.util.HashSet<>(streams(l).values()).size() > 1) return;
        java.util.Set<String> took = new java.util.HashSet<>();
        for (Sent s : l) if (s.device() != null) took.add(s.device() + "@" + s.birth() + "#" + s.seq());
        for (Emitted x : out) if (x instanceof Emitted.SessionEvent s && !s.kind().equals("seq-gap") && s.birthPublishTs() != null)
            assertTrue(took.contains(s.device() + "@" + s.birthPublishTs() + "#" + s.atSeq()), "seed " + seed + ": " + s);
    }

    @Test
    void randomHistoriesKeepTheRecordsAndDeathsOfTheLastTwoBirthsInTheirSession() {
        int records = 0, deaths = 0;
        for (int seed = 0; seed < 5_000; seed++) {
            java.util.Random r = new java.util.Random(seed);
            List<Sent> sent = history(r), l = delivered(sent, r);
            List<Emitted> out = run(l);
            List<String> written = out.stream().filter(Emitted.ProcessMessage.class::isInstance).map(Emitted.ProcessMessage.class::cast)
                .map(m -> key(m.device(), m.birthPublishTs(), m.seq(), m.publishTs())).toList();
            noRecordOfAnotherBirth(seed, sent, out);
            java.util.Set<String> ids = new java.util.HashSet<>();
            for (Emitted.SessionEvent x : kind(out, "session-down")) assertTrue(ids.add(x.device() + "@" + x.birthPublishTs() + "#" + x.atSeq()), "seed " + seed + ": the same end twice: " + x);
            endsNameTheirBirth(seed, l, out);
            if (l.equals(sent) && l.stream().noneMatch(s -> s.frame() == null)) assertEquals(0, kind(out, "seq-gap").size(), "seed " + seed + ": nothing was lost");
            // What must be kept: messages of the latest birth and of the one before it, for a device seen under that birth. In a birth of
            // more than half the range of the seq the order around a death cannot be told. Nor is the latest birth judged once a message
            // came whose stream is of neither birth: its number cannot be placed, and it counts as one of the latest birth.
            Map<Long, String> stream = streams(l);
            List<Long> births = new ArrayList<>();
            java.util.Set<String> seen = new java.util.HashSet<>();
            boolean blind = false;
            for (Sent s : l) {
                if (s.frame() == null) blind = true;
                if (s.kind().equals("NBIRTH")) { births.add(0, s.birth()); blind = false; }
                if (!s.kind().startsWith("D")) continue;
                int age = births.indexOf(s.birth());
                if (age > 1 && births.subList(0, 2).stream().noneMatch(b -> stream.get(b).equals(stream.get(s.birth())))) blind = true;
                if (blind && age == 0) continue;
                String device = s.device() + "@" + s.birth();
                if (age == 0) seen.add(device);
                if (age > 1 || !seen.contains(device) || sent.stream().filter(x -> x.birth() == s.birth()).count() > 120) continue;
                if (s.kind().equals("DDATA")) { records++; assertTrue(written.contains(key(s.device(), s.birth(), s.seq(), s.at())), "seed " + seed + ": lost " + s); }
                if (!s.kind().equals("DDEATH")) continue;
                deaths++;
                // The time from the death on is covered: by an end from then or earlier, or by a gap that reaches the written end.
                List<Emitted.SessionEvent> mine = java.util.stream.Stream.concat(kind(out, "session-down").stream(), kind(out, "seq-gap").stream())
                    .filter(x -> x.device().equals(s.device()) && x.birthPublishTs() == s.birth()).toList();
                assertTrue(mine.stream().anyMatch(x -> x.kind().equals("session-down") && ((long) x.payload().get("from") <= s.at()
                    || mine.stream().anyMatch(g -> g.kind().equals("seq-gap") && (long) g.payload().get("from") <= s.at() && g.payload().get("to").equals(x.payload().get("from"))))),
                    "seed " + seed + ": down too late for " + s + " in " + mine);
            }
        }
        assertTrue(records > 10_000 && deaths > 1_000, records + " records, " + deaths + " deaths");
    }

    /** An NBIRTH can be lost, or come after messages of its own birth: still no record of another birth of its stream. */
    @Test
    void randomHistoriesWithLostAndLateNodeBirthsPutNoRecordInAnotherBirth() {
        for (int seed = 0; seed < 5_000; seed++) {
            java.util.Random r = new java.util.Random(seed);
            List<Sent> l = new ArrayList<>(delivered(history(r), r));
            l.removeIf(s -> s.kind().equals("NBIRTH") && r.nextInt(6) == 0);
            for (int i = 0; i < l.size(); i++) if (l.get(i).kind().equals("NBIRTH") && r.nextInt(3) == 0) l.add(Math.min(l.size() - 1, i + r.nextInt(8)), l.remove(i));
            BridgeCore core = new BridgeCore(Map.of());
            List<Emitted> out = new ArrayList<>();
            Map<String, Object> ends = new java.util.HashMap<>(), by = new java.util.HashMap<>();
            for (Sent x : l) {
                List<Emitted> now = x.frame() == null ? core.connectionLost() : core.accept(x.frame());
                out.addAll(now);
                for (Emitted.SessionEvent s : kind(now, "session-down")) {
                    String id = s.device() + "@" + s.birthPublishTs() + "#" + s.bdSeq() + "#" + s.atSeq();
                    Object other = ends.put(id, s.payload()), first = by.put(id, core.endedByNextBirth(s) ? "the next connection" : x.kind());
                    // Two contents only where the NBIRTH of another connection wrote the first end: a late DDEATH still writes its own.
                    assertTrue(other == null || other.equals(s.payload()) || ("the next connection".equals(first) && x.kind().equals("DDEATH")), "seed " + seed + ": " + s + " after " + other);
                }
            }
            noRecordOfAnotherBirth(seed, l, out);
        }
    }

    // --- W28: the substitute time ---

    static Frame marked(Frame f, int... metrics) { return edit(f, p -> { for (int i : metrics) add(p, i, "timestamp_origin", str("muninn-read-start")); }); }
    static Emitted.ProcessMessage message(List<Emitted> l) { return (Emitted.ProcessMessage) l.stream().filter(Emitted.ProcessMessage.class::isInstance).findFirst().orElseThrow(); }

    @Test
    void aMarkedMetricIsWrittenLikeOneWithoutATimestamp() {
        Frame without = edit(ddata(E, D, 2, B1 + 2000), p -> { p.getMetricsBuilder(0).clearTimestamp(); p.getMetricsBuilder(1).clearTimestamp(); });
        String expected = new String(Records.message(message(feed(cat(session(0, B1, 1), f(without))))));
        assertEquals(expected, new String(Records.message(message(feed(cat(session(0, B1, 1), f(marked(ddata(E, D, 2, B1 + 2000), 0, 1))))))));
        Emitted.ProcessMessage one = message(feed(cat(session(0, B1, 1), f(marked(ddata(E, D, 2, B1 + 2000), 0)))));
        assertNull(one.members().get(0).sourceTs());
        assertEquals(B1 + 2000, one.members().get(1).sourceTs());
    }

    @Test
    void aSubstituteTimeBoundsNothing() {
        List<Emitted> out = feed(f(nbirth(E, 0, B1), marked(dbirth(E, D, 1, B1 + 1000), 0, 1), ddata(E, D, 2, B1 + 2000), marked(ddata(E, D, 4, B1 + 90_000), 0, 1),
            ddata(E, D, 5, B1 + 5000), marked(ddata(E, D, 6, B1 + 99_000), 0, 1), ndeath(E, 0, B1 + 6000)));
        assertEquals(Map.of("from", B1 + 2000, "to", B1 + 5000, "missing", 1L), kind(out, "seq-gap").get(0).payload());
        assertEquals(B1 + 5000, kind(out, "session-down").get(0).payload().get("from"));
        List<Emitted> birthOnly = feed(f(nbirth(E, 0, B1), marked(dbirth(E, D, 1, B1 + 1000), 0, 1), ndeath(E, 0, B1 + 6000)));
        assertEquals(B1, kind(birthOnly, "session-down").get(0).payload().get("from"));
    }

    static Stream<Edit> broken() {
        return Stream.of(p -> add(p, 0, "timestamp_origin", str("somebody-else")), p -> add(p, 0, "timestamp_origin", num(1)),
            p -> add(p, 0, "timestamp_origin", str("muninn-read-start").toBuilder().setIsNull(true).build()),
            p -> { add(p, 0, "timestamp_origin", str("muninn-read-start")); add(p, 0, "timestamp_origin", str("muninn-read-start")); },
            p -> { add(p, 0, "timestamp_origin", str("muninn-read-start")); p.getMetricsBuilder(0).clearTimestamp(); });
    }

    @ParameterizedTest @MethodSource("broken")
    void aBrokenMarkIsNoSourceTimeAndIsCounted(Edit mark) {
        BridgeCore core = new BridgeCore(Map.of());
        Emitted.ProcessMessage m = message(feed(core, cat(session(0, B1, 1), f(edit(ddata(E, D, 2, B1 + 2000), mark)))));
        assertNull(m.members().get(0).sourceTs());
        assertEquals(true, m.members().get(0).value());
        assertEquals(1, core.brokenTimestampOrigins());
        RunRecord run = new RunRecord();
        run.brokenTimestampOrigins(core.brokenTimestampOrigins());
        assertEquals(1L, run.toMap(List.of()).get("brokenTimestampOrigins"));
        assertFalse(new RunRecord().toMap(List.of()).containsKey("brokenTimestampOrigins"));
    }

    @Test
    void aCorrectMarkIsNoFault() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, cat(session(0, B1, 1), f(marked(ddata(E, D, 2, B1 + 2000), 0, 1))));
        assertEquals(0, core.brokenTimestampOrigins());
    }

    // --- the edges of these rules, each one a change that no other test noticed ---

    @Test
    void theEndABirthWritesStartsAtTheLastObservationOfEachDevice() {
        List<Emitted> out = then(cat(seven(), f(born(ddata(E, D2, 3, B1 + 3000), 7))), born(nbirth(E, 0, B2), 8));
        assertEquals(List.of(down(D, B1, 1, B1 + 1000), down(D2, B1, 3, B1 + 3000)), downs(out));
    }

    @Test
    void aRequestDoesNotExplainABirthWhoseDataCameFirst() {
        List<Emitted> out = then(cat(seven(), f(ncmdRebirth(E, B2), born(ddata(E, D2, 2, B2 + 2000), 8))), born(nbirth(E, 0, B2), 8));
        assertEquals(List.of(D, D2), kind(out, "session-down").stream().map(Emitted.SessionEvent::device).toList());
    }

    @Test
    void aSmallerMissedNumberDoesNotReplaceTheLargest() {
        assertEquals(List.of("earlier-birth"), reasons(then(cat(seven(), f(born(ddata(E, D2, 2, B2 + 9000), 9), born(ddata(E, D, 3, B2 + 2000), 8))), born(nbirth(E, 0, B2), 8))));
    }

    @Test
    void theDeathOfOneMissedBirthIsNotAppliedToAnother() {
        Frame of8 = born(ddeath(D, 3, B2 + 3000), 8);
        for (List<Frame> missed : List.of(f(of8), f(born(ddata(E, D2, 2, B2 + 9000), 9), of8)))
            assertEquals(List.of(), kind(then(cat(seven(), missed), born(nbirth(E, 0, B2 + 8000), 9)), "session-up"));
    }

    @Test
    void whatADeathBeforeItsNodeBirthOvertookIsAGap() {
        List<Emitted.SessionEvent> gaps = kind(then(cat(seven(), f(born(ddeath(D, 3, B2 + 3000), 8))), born(nbirth(E, 0, B2), 8)), "seq-gap").stream().filter(g -> g.birthPublishTs() == B2).toList();
        assertEquals(List.of(D), gaps.stream().map(Emitted.SessionEvent::device).toList());
        assertEquals(B2, gaps.get(0).birthPublishTs());
        assertEquals(B2 + 3000, gaps.get(0).payload().get("to"));
        assertEquals(2L, gaps.get(0).payload().get("missing"));
    }

    @Test
    void aDeathAtTheTimeOfTheWrittenEndIsARepeatAndStillPlacesLateData() {
        List<Frame> before = cat(seven(), f(born(ddata(E, D, 3, B1 + 3000), 7)), eight());
        List<Emitted> out = then(before, born(ddeath(D, 5, B1 + 3000), 7), born(ddata(E, D, 4, B1 + 2900), 7), born(ddata(E, D, 6, B1 + 3100), 7));
        assertEquals(List.of("repeat-death", "device-dead"), reasons(out));
        assertEquals(List.of(4L), seqs(out));
        assertEquals(List.of(), downs(out));
    }

    @Test
    void aDeviceThatDiedUnderAnOlderConnectionIsNotNamedByTheDeathOfThatConnection() {
        List<Emitted> out = then(cat(seven(), f(born(nbirth(E, 1, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8), born(ddeath(D, 3, B1 + 3000), 7))), ndeath(E, 0, B1 + 9000));
        assertEquals(List.of(D2), kind(out, "stale-death").stream().map(Emitted.SessionEvent::device).toList());
    }

    @Test
    void aDeathHalfTheRangeAheadMovesNoSeq() {
        List<Emitted> out = then(seven(), ddeath(D, 131, B1 + 9000), ddata(E, D2, 3, B1 + 9500));
        assertEquals(List.of(List.of(D, B1, 131L, B1 + 1000, B1 + 9000, 128L)), gaps(out), "none for the other device");
    }

    @Test
    void refusedBirthsAndDeathsOfADeviceTakeTheirSeq() {
        List<Frame> dead = cat(seven(), f(born(ddeath(D, 3, B1 + 3000), 7)));
        for (Frame x : f(born(dbirth(E, D, 4, B1 + 3500), 7), born(ddeath(D, 4, B1 + 3500), 7))) {
            List<Emitted> out = then(dead, x, born(ddata(E, D2, 5, B1 + 5000), 7));
            assertEquals(1, reasons(out).size(), x.topic());
            assertEquals(List.of(), gaps(out), x.topic());
        }
    }

    @Test
    void aDeathWithoutANumberOfADeviceNotBackYetIsARepeat() {
        List<Emitted> out = then(cat(seven(), f(born(ddeath(D, 3, B1 + 3000), 7), born(nbirth(E, 0, B2), 8))), ddeath(D, 1, B2 + 1000));
        assertEquals(List.of("repeat-death"), reasons(out));
        assertEquals(List.of(), events(out));
    }

    @Test
    void dataWithSeqZeroThatNamesTheBirthIsNoLostBirth() {
        List<Emitted> out = then(seven(), born(ddata(E, D, 0, B1 + 5000), 7));
        assertEquals(List.of(0L), seqs(out));
        assertEquals(List.of(), reasons(out));
    }

    @Test
    void aBrokenMarkOnTheMetricOfADeathIsNotCounted() {
        BridgeCore core = new BridgeCore(Map.of());
        Frame broken = edit(ddeath(D, 3, B1 + 3000), p -> add(p, 0, "timestamp_origin", num(1)));
        feed(core, cat(seven(), f(broken)));
        assertEquals(0, core.brokenTimestampOrigins());
        feed(core, cat(eight(), f(edit(ddata(E, D, 3, B2 + 3000), p -> add(p, 0, "timestamp_origin", num(1))))));
        assertEquals(1, core.brokenTimestampOrigins());
    }

    @Test void anEstimatedAndAnActualEndNeverShareOneIdentity() {
        List<Frame> l = new ArrayList<>(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 100), 7), born(dbirth(E, D2, 2, B1 + 200), 7)));
        long at = B1 + 200;
        for (int s = 3; s <= 256; s++) l.add(born(ddata(E, D2, s % 256, at += 10), 7));
        l.addAll(f(born(ddata(E, D2, 2, at + 100), 7), born(nbirth(E, 0, at + 1000), 8), born(ddeath(D, 1, at + 50), 7)));
        List<String> ids = kind(feed(l), "session-down").stream().filter(x -> x.device().equals(D)).map(x -> x.birthPublishTs() + "#" + x.atSeq()).toList();
        assertEquals(ids.size(), new java.util.HashSet<>(ids).size(), "same id: " + ids);
    }
    @Test void aRecordOfAnEarlierBirthIsKeptAlsoAfterTheNodeDied() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddeath(D, 3, B1 + 3000), 7), born(nbirth(E, 1, B2), 8),
            born(dbirth(E, D, 1, B2 + 1000), 8), ndeath(E, 1, B2 + 2000), born(ddata(E, D, 2, B1 + 2000), 7)));
        assertEquals(List.of(2L), seqs(out), "reasons " + reasons(out));
    }
    @Test void aDeathFromTwoBirthsAgoDoesNotEndADeviceThatCameBack() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(nbirth(E, 0, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8),
            ncmdRebirth(E, B2 + 5000), born(nbirth(E, 0, B2 + 5000), 9), born(ddeath(D, 2, B1 + 2000), 7), ndeath(E, 0, B2 + 9000)));
        assertTrue(kind(out, "session-down").stream().anyMatch(x -> x.birthPublishTs() != B1), "no end after birth 7: " + events(out));
    }
    @Test void dataAfterTheDeathInItsMillisecondIsRefused() {
        List<Emitted> out = feed(f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddeath(D, 2, B1 + 3050), 7), born(ddata(E, D, 3, B1 + 3000), 7)));
        assertEquals(List.of(), seqs(out));
    }
    @Test void aHugeSeqIsMalformedInANodeBirthToo() {
        assertEquals(List.of("malformed"), reasons(feed(f(edit(nbirth(E, 0, B1), x -> x.setSeq(1L << 53))))));
    }

    // --- the birth a device belongs to, and the request that explains a birth ---

    /** Births 7 and 8 on one connection, 8 by request; only D2 came back under 8. */
    private static List<Frame> onlyD2Back() {
        return cat(seven(), f(born(ddata(E, D, 3, B1 + 3000), 7), ncmdRebirth(E, B2 - 10), born(nbirth(E, 0, B2), 8), born(dbirth(E, D2, 1, B2 + 1000), 8)));
    }

    @Test
    void aDeviceThatDidNotComeBackEndsInItsOwnBirthWithTheConnection() {
        assertEquals(List.of(down(D, B1, 3, B1 + 3000), down(D2, B2, 1, B2 + 1000)), downs(then(onlyD2Back(), ndeath(E, 0, B2 + 9000))));
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, onlyD2Back());
        assertEquals(List.of(down(D, B1, 3, B1 + 3000), down(D2, B2, 1, B2 + 1000)), downs(core.connectionLost()));
    }

    @Test
    void aDeviceThatDidNotComeBackEndsWithTheNextNodeBirthWhateverItsConnection() {
        long b3 = B2 + 60_000;
        List<Emitted> requested = then(cat(onlyD2Back(), f(ncmdRebirth(E, b3 - 10))), born(nbirth(E, 0, b3), 9));
        assertEquals(List.of(down(D, B1, 3, B1 + 3000)), downs(requested), "D2 may still come back under 9");
        assertEquals(List.of(down(D, B1, 3, B1 + 3000), down(D2, B2, 1, B2 + 1000)), downs(then(onlyD2Back(), born(nbirth(E, 1, b3), 9))), "another connection");
        assertEquals(List.of(down(D, B1, 3, B1 + 3000), down(D2, B2, 1, B2 + 1000)), downs(then(onlyD2Back(), born(nbirth(E, 0, b3), 9))), "a birth of Muninn's own");
        List<Emitted> second = then(onlyD2Back(), nbirth(E, 0, b3));
        assertEquals(List.of(ev("session-down", D, B1, 0, 3L), ev("session-ambiguous", D2, B2, 0, 1L)), events(second), "a second birth without a request");
        assertEquals(List.of(), reasons(second));
    }

    @Test
    void theEndOfADeviceThatDidNotComeBackIsNotAfterTheBirthItMissed() {
        List<Frame> ahead = cat(seven(), f(born(ddata(E, D, 3, B2 + 5000), 7), ncmdRebirth(E, B2 - 10), born(nbirth(E, 0, B2), 8), born(dbirth(E, D2, 1, B2 + 1000), 8)));
        assertEquals(down(D, B1, 3, B2), downs(then(ahead, ndeath(E, 0, B2 + 9000))).get(0));
        assertEquals(down(D, B1, 3, B2), downs(then(ahead, born(nbirth(E, 1, B2 + 60_000), 9))).get(0));
    }

    @Test
    void ambiguousAndStaleDeathsNameTheBirthOfEachDevice() {
        // a DBIRTH repeated without its NBIRTH leaves the boundary unknown
        List<Emitted> lost = then(onlyD2Back(), dbirth(E, D2, 1, B2 + 5000), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(ev("seq-gap", D, B1, 0, 3L), ev("seq-gap", D2, B2, 0, 1L), ev("session-ambiguous", D, B1, 0, 3L), ev("session-ambiguous", D2, B2, 0, 1L)), events(lost));
        List<Emitted> stale = then(cat(onlyD2Back(), f(born(nbirth(E, 1, B2 + 60_000), 9))), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(ev("stale-death", D2, B2, 0, 1L)), events(stale), "D has its end already");
    }

    @Test
    void aLossUnderTheNewBirthIsNoLossOfADeviceThatDidNotComeBack() {
        List<Emitted> out = then(onlyD2Back(), born(ddata(E, D2, 4, B2 + 4000), 8));
        assertEquals(List.of(List.of(D2, B2, 4L, B2 + 1000, B2 + 4000, 2L)), gaps(out));
    }

    @Test
    void theLateDeathOfADeviceThatDidNotComeBackIsItsOnlyEnd() {
        assertEquals(List.of(down(D, B1, 4, B1 + 4000), down(D2, B2, 1, B2 + 1000)),
            downs(then(onlyD2Back(), born(ddeath(D, 4, B1 + 4000), 7), ndeath(E, 0, B2 + 9000))));
    }

    /** The second birth under {@code between}: continued (a rebirth) or not (session-ambiguous). */
    private static boolean continued(Frame... between) {
        List<Emitted> out = then(cat(session(0, B1, 2), f(between)), nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000));
        boolean rebirth = (boolean) kind(out, "session-up").get(0).payload().get("rebirth");
        assertEquals(rebirth, kind(out, "session-ambiguous").isEmpty(), events(out).toString());
        return rebirth;
    }

    @Test
    void aRequestExplainsOnlyABirthSoonAfterIt() {
        long received = nbirth(E, 0, B2).receivedAt();
        assertTrue(continued(ncmdRebirth(E, received - BridgeCore.REQUEST_MS)));
        assertFalse(continued(ncmdRebirth(E, received - BridgeCore.REQUEST_MS - 1)));
        assertTrue(continued(ncmdRebirth(E, received - BridgeCore.REQUEST_MS - 1), ncmdRebirth(E, received - 5)), "the last request counts");
        assertTrue(continued(ncmdRebirth(E, received + 50)), "the clock of the bridge was set back");
        assertFalse(continued());
    }

    @Test
    void aRequestEndsWithItsConnection() {
        for (Frame end : f(ndeath(E, 0, B1 + 9000), ndeath(E, 0, B1 - 20))) {
            List<Emitted> out = then(cat(session(0, B1, 2), f(ncmdRebirth(E, B2 - 10), end)), nbirth(E, 1, B2), dbirth(E, D, 1, B2 + 1000));
            assertEquals(false, kind(out, "session-up").get(0).payload().get("rebirth"));
        }
        List<Emitted> first = feed(f(ncmdRebirth(E, B1 - 10), nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000)));
        assertEquals(false, kind(first, "session-up").get(0).payload().get("rebirth"), "no connection was open");
        List<Emitted> unknown = then(cat(session(0, B1, 2), f(dbirth(E, D, 1, B1 + 5000), ncmdRebirth(E, B2 - 10), ndeath(E, 0, B1 + 9000))), nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000));
        assertEquals(false, kind(unknown, "session-up").get(0).payload().get("rebirth"), "a death with an unknown boundary");
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, cat(session(0, B1, 2), f(ncmdRebirth(E, B2 - 10))));
        core.connectionLost();
        assertEquals(false, kind(feed(core, f(nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000))), "session-up").get(0).payload().get("rebirth"));
    }

    @Test
    void neitherAStaleDeathNorARefusedBirthEndsARequest() {
        long b3 = B2 + 60_000;
        List<Frame> two = cat(seven(), f(born(nbirth(E, 1, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8), ncmdRebirth(E, b3 - 10)));
        for (Frame x : f(ndeath(E, 0, B1 + 9000), born(nbirth(E, 0, B1), 7))) {
            List<Emitted> out = then(cat(two, f(x)), born(nbirth(E, 1, b3), 9), born(dbirth(E, D, 1, b3 + 1000), 9));
            assertEquals(true, kind(out, "session-up").get(0).payload().get("rebirth"), x.topic());
            assertEquals(List.of(), downs(out), x.topic());
        }
    }

    @Test
    void aRequestIsNotForAnotherConnection() {
        long b3 = B2 + 1000;
        List<Emitted> out = then(cat(session(0, B1, 2), f(ncmdRebirth(E, B2))), nbirth(E, 1, B2), dbirth(E, D, 1, B2 + 100), nbirth(E, 1, b3), dbirth(E, D, 1, b3 + 100));
        assertEquals(List.of(false, false), kind(out, "session-up").stream().map(x -> x.payload().get("rebirth")).toList());
        assertEquals(1, kind(out, "session-ambiguous").size());
    }

    @Test
    void aDeathThatFitsNoConnectionEndsNoRequest() {
        List<Emitted> out = then(cat(session(0, B1, 2), f(ncmdRebirth(E, B2), ndeath(E, 9, B1 + 9000))), nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 100));
        assertEquals(true, kind(out, "session-up").get(0).payload().get("rebirth"));
    }

    // --- a device whose DBIRTH was lost together with data ---

    private static List<Object> gapsOf(String device, List<Emitted> out) { return gaps(out).stream().filter(g -> ((List<?>) g).get(0).equals(device)).toList(); }
    private static Frame timeless(String device, long seq, long ts) { return device("DDATA", E, device, seq, ts, scan(null)); }

    /** D is up; the DBIRTH of D2 (seq 2) and its first data (seq 3) are lost; the data of D (seq 4) shows it. */
    private static List<Frame> dbirthLost(boolean rebirth) {
        List<Frame> own = f(nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000), ddata(E, D, 4, B2 + 4000));
        return rebirth ? cat(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 2000), ncmdRebirth(E, B2)), own) : own;
    }

    @Test
    void aDeviceWhoseBirthWasLostTakesPartInTheLossesBeforeItsFirstMessage() {
        List<Object> loss = List.of(D2, B2, 4L, B2 + 1000, B2 + 4000, 2L);
        for (boolean rebirth : new boolean[]{false, true}) {
            List<Frame> before = dbirthLost(rebirth);
            assertEquals(List.of(loss), gapsOf(D2, then(before, ddata(E, D2, 5, B2 + 5000), dbirth(E, D2, 2, B2 + 2000), ddata(E, D2, 6, B2 + 6000)).stream()
                .filter(x -> !(x instanceof Emitted.SessionEvent s) || s.atSeq() == 4L).toList()), "once");
            List<Emitted> death = then(before, ddeath(D2, 5, B2 + 5000));
            assertEquals(List.of(loss), gapsOf(D2, death));
            assertEquals(List.of(down(D2, B2, 5, B2 + 5000)), downs(death));
            assertEquals(List.of(), gapsOf(D2, then(before, dbirth(E, D2, 5, B2 + 5000))), "its DBIRTH is the first message it sent");
        }
    }

    @Test
    void eachLossKeepsItsOwnTimeAndSeq() {
        List<Frame> before = cat(dbirthLost(false), f(ddata(E, D, 5, B2 + 5000), ddata(E, D, 7, B2 + 7000)));
        assertEquals(List.of(List.of(D2, B2, 4L, B2 + 1000, B2 + 4000, 2L), List.of(D2, B2, 7L, B2 + 5000, B2 + 7000, 1L), List.of(D2, B2, 10L, B2 + 7000, B2 + 10_000, 2L)),
            gapsOf(D2, then(before, ddata(E, D2, 10, B2 + 10_000))), "two closed ones and the one its own message shows");
        assertEquals(List.of(), gapsOf(D2, then(cat(before, f(nbirth(E, 1, B2 + 60_000), dbirth(E, D, 1, B2 + 61_000))), ddata(E, D2, 2, B2 + 62_000))), "of another birth");
    }

    @Test
    void aLossThatWaitsForItsTimeWaitsForTheNewDeviceToo() {
        List<Frame> waiting = f(nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000), timeless(D, 4, B2 + 4000));
        assertEquals(List.of(List.of(D2, B2, 4L, B2 + 1000, B2 + 5000, 2L)), gapsOf(D2, then(waiting, ddata(E, D2, 5, B2 + 5000))));
        // the death of the only device known so far ends nothing for the other one
        assertEquals(List.of(List.of(D2, B2, 4L, B2 + 1000, B2 + 8000, 2L)), gapsOf(D2, then(waiting, ddeath(D, 5, B2 + 4500), ddata(E, D2, 6, B2 + 8000))));
        // no device was up when the loss showed
        Frame node = new Frame(topic("DDATA", E, D).replace("DDATA", "NDATA").replace("/" + D, ""), ddata(E, D, 3, B2 + 3000).payload(), B2 + 3000);
        assertEquals(List.of(List.of(D2, B2, 3L, B2, B2 + 3000, 2L)), gapsOf(D2, then(f(nbirth(E, 0, B2), node), ddata(E, D2, 4, B2 + 4000))));
    }

    @Test
    void manyLossesAreKeptInBoundedSpaceAndAllCovered() {
        List<Frame> l = new ArrayList<>(f(nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000)));
        int n = BridgeCore.LOSSES + 10;
        for (int i = 0; i < n; i++) l.add(ddata(E, D, (3 + 2 * i) % 256, B2 + 3000 + 2000L * i));
        List<Object> g = gapsOf(D2, then(l, ddata(E, D2, (2 + 2 * n) % 256, B2 + 3000 + 2000L * n)));
        assertEquals(BridgeCore.LOSSES, g.size());
        assertEquals(List.of(D2, B2, 3L + 2 * 10, B2 + 1000, B2 + 3000 + 2000L * 10, 11L), g.get(0), "the oldest 11 as one");
    }

    @Test
    void suchABirthIsNotMarkedAsARebirth() {
        List<Emitted> out = then(cat(session(0, B1, 2), f(ncmdRebirth(E, B2), ddata(E, D, 0, B2 + 50))), nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 100));
        assertEquals(false, kind(out, "session-up").get(0).payload().get("rebirth"));
    }

    @Test
    void birthsTooLateForTheirRequestAreCounted() {
        for (long wait : new long[]{BridgeCore.REQUEST_MS, BridgeCore.REQUEST_MS + 1}) {
            BridgeCore core = new BridgeCore(Map.of());
            long at = nbirth(E, 0, B2).receivedAt();
            for (Frame x : cat(session(0, B1, 2), f(ncmdRebirth(E, at - wait), nbirth(E, 0, B2)))) core.accept(x);
            assertEquals(wait > BridgeCore.REQUEST_MS ? 1 : 0, core.lateRebirths());
            RunRecord run = new RunRecord();
            run.lateRebirths(core.lateRebirths());
            assertEquals(wait > BridgeCore.REQUEST_MS ? 1L : null, run.toMap(List.of()).get("lateRebirths"));
            // also when a message of the new birth came first: the request explains nothing then, but its answer was as late
            BridgeCore overtaken = new BridgeCore(Map.of());
            List<Emitted> out = new ArrayList<>();
            for (Frame x : cat(seven(), f(ncmdRebirth(E, at - wait), born(ddata(E, D, 2, B2 + 2000), 8), born(nbirth(E, 0, B2), 8), born(dbirth(E, D, 1, B2 + 1000), 8)))) out.addAll(overtaken.accept(x));
            assertEquals(wait > BridgeCore.REQUEST_MS ? 1 : 0, overtaken.lateRebirths());
            List<Emitted.SessionEvent> ups = kind(out, "session-up");
            assertEquals(false, ups.get(ups.size() - 1).payload().get("rebirth"));
        }
    }

    @Test
    void aRepeatedEndStaysOnRecordWhenAnotherDeviceEnds() {
        List<Frame> before = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 2000), ncmdRebirth(E, B2), nbirth(E, 0, B2), dbirth(E, D2, 1, B2 + 1000), ndeath(E, 9, B2 + 2000));
        List<Emitted> out = then(before, nbirth(E, 0, B2 + 60_000));
        assertEquals(1, downs(out).size(), "D did not come back");
        assertEquals(List.of("repeat-death"), out.stream().filter(x -> x instanceof Emitted.DeadLetter).map(x -> ((Emitted.DeadLetter) x).reason()).toList());
    }

    // --- an end that closes, and a connection that ends while a birth is missing ---

    // --- messages that a later birth or a missing one overtook ---

    /** Birth 7 is open and a missing NBIRTH is signalled by a message without a number. */
    static List<Frame> signalled() { return cat(seven(), f(ddata(E, D, 0, B2 + 1000))); }

    @Test
    void aMessageOfTheOpenBirthIsStillARecordAfterTheSignal() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, signalled());
        List<Emitted> out = feed(core, f(born(ddata(E, D, 5, B1 + 5000), 7), born(ddata(E, D, 4, B1 + 4000), 7), ddata(E, D, 1, B2 + 1500), born(ddata(E, "site:line2:station9", 6, B1 + 6000), 7)));
        assertEquals(List.of(5L, 4L), seqs(out));
        assertEquals(List.of("missing-birth", "earlier-birth"), reasons(out), "the signal stays");
        assertEquals(List.of(), events(out), "what is missing is written at the end");
        for (long bdSeq : new long[]{0, 1}) {
            List<Emitted> next = then(cat(signalled(), f(born(ddata(E, D, 5, B1 + 5000), 7), born(ddata(E, D, 4, B1 + 4000), 7))), nbirth(E, bdSeq, B2));
            assertEquals(List.of(List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 2L), List.of(D2, B1, 2L, B1 + 1000, B1 + 1000, 2L)), gaps(next));
            assertTrue(kind(next, "seq-gap").stream().allMatch(g -> g.bdSeq() == 0), "of the old connection");
        }
        List<Emitted> later = then(cat(signalled(), f(born(ddata(E, D, 5, B1 + 5000), 7))), born(nbirth(E, 0, B2), 8));
        assertEquals(2, downs(later).size());
        assertTrue(gaps(later).contains(List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 2L)), "the next birth may close the end before the gap's");
        // a record without a source time moves only the seq
        assertEquals(List.of(6L, 2L), kind(then(cat(signalled(), f(born(ddata(E, D, 5, B1 + 5000), 7), born(timeless(D, 6, B1 + 6000), 7))), nbirth(E, 1, B2)), "seq-gap").stream().map(Emitted.SessionEvent::atSeq).toList());
        assertEquals(List.of(List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 2L)), gaps(then(cat(signalled(), f(born(ddata(E, D, 5, B1 + 5000), 7))), ndeath(E, 0, B2 + 9000))).stream()
            .filter(x -> ((List<?>) x).get(0).equals(D) && ((List<?>) x).get(2).equals(5L)).toList());
    }

    @Test
    void aDeviceDeathOfTheOpenBirthEndsItAfterTheSignal() {
        List<Emitted> out = then(signalled(), born(ddata(E, D, 4, B1 + 4000), 7), born(ddeath(D, 6, B1 + 6000), 7), born(ddeath(D, 6, B1 + 6000), 7), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(down(D, B1, 6, B1 + 6000)), downs(out));
        assertTrue(gaps(out).contains(List.of(D, B1, 6L, B1 + 1000, B1 + 6000, 3L)), gaps(out).toString());
        assertEquals(List.of("repeat-death"), reasons(out));
    }

    @Test
    void theNumberOfABirthWhoseConnectionEndedIsNotReadAfterTheBridgeLostTheBroker() {
        for (List<Frame> before : List.of(seven(), signalled())) {
            BridgeCore core = new BridgeCore(Map.of());
            feed(core, before);
            core.connectionLost();
            List<Emitted> out = feed(core, f(born(ddata(E, D, 5, B1 + 5000), 7), born(ddeath(D, 6, B1 + 6000), 7)));
            assertEquals(2, reasons(out).size());
            assertEquals(2, out.size());
        }
    }

    @Test
    void aDeviceWhoseEndWasWrittenBeforeStillGetsTheGapAfterTheSignal() {
        // the NDEATH of no connection wrote the session-ambiguous of D; the ends below have its identity and are not written again
        List<Frame> before = cat(seven(), f(ndeath(E, 9, B1 + 1500), ddata(E, D2, 0, B2 + 1000), born(ddata(E, D, 5, B1 + 5000), 7)));
        for (Frame end : f(nbirth(E, 1, B2), ndeath(E, 9, B1 + 9000))) {
            List<Emitted> out = then(before, end);
            assertEquals(List.of(), kind(out, "session-ambiguous").stream().filter(x -> x.device().equals(D)).toList());
            assertTrue(gaps(out).contains(List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 2L)), gaps(out).toString());
        }
    }

    @Test
    void theSeqOfTheGapAfterTheSignalIsTheLastOneOfTheDevice() {
        List<Frame> before = f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(ddata(E, D, 5, B1 + 5000), 7), ddata(E, D, 0, B2 + 1000));
        assertEquals(List.of(5L), kind(then(cat(before, f(born(ddata(E, D, 4, B1 + 4000), 7))), nbirth(E, 1, B2)), "seq-gap").stream().map(Emitted.SessionEvent::atSeq).toList());
        List<Frame> far = f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), ddata(E, D, 0, B2 + 1000), born(ddata(E, D, 100, B1 + 5000), 7), born(ddata(E, D, 150, B1 + 6000), 7));
        assertEquals(List.of(150L), kind(then(far, nbirth(E, 1, B2)), "seq-gap").stream().map(Emitted.SessionEvent::atSeq).toList());
        assertEquals(List.of(6L), kind(then(cat(before, f(born(ddata(E, D, 6, B1 + 6000), 7), born(ddata(E, D, 4, B1 + 4000), 7))), nbirth(E, 1, B2)), "seq-gap").stream().map(Emitted.SessionEvent::atSeq).toList());
    }

    @Test
    void theGapAfterTheSignalEndsAtTheEndOfItsOwnDevice() {
        // D2 was seen later than D; the next birth of the same connection ends each at its own last observation
        List<Frame> before = f(born(nbirth(E, 0, B1), 7), born(dbirth(E, D, 1, B1 + 1000), 7), born(dbirth(E, D2, 2, B1 + 9000), 7), ddata(E, D, 0, B2 - 1000));
        assertEquals(List.of(List.of(D, B1, 1L, B1 + 1000, B1 + 1000, 0L), List.of(D2, B1, 2L, B1 + 9000, B1 + 9000, 0L)), gaps(then(before, born(nbirth(E, 0, B2), 8))));
    }

    @Test
    void aLateDeathOfADeviceThatIsNotBackWritesItsGapAfterTheSignalToo() {
        List<Frame> before = cat(onlyD2Back(), f(ddata(E, D2, 0, B2 + 2000)));
        for (long[] x : new long[][]{{4, 0}, {6, 2}, {2, 0}}) {   // the last one comes after later messages of its birth
            List<Emitted> out = then(before, born(ddeath(D, x[0], B1 + 7000), 7));
            assertEquals(List.of(down(D, B1, x[0], B1 + 7000)), downs(out));
            assertEquals(List.of(List.of(D, B1, x[0], B1 + 3000, B1 + 7000, x[1])), gaps(out).stream().filter(g -> ((List<?>) g).get(0).equals(D)).toList());
        }
        // its own records since the signal are in the gap, and so is what its birth shows as missing before the death
        List<Frame> late = cat(before, f(born(device("DDATA", E, D, 4, B1 + 4000, scan(B1 + 1500)), 7)));
        assertEquals(List.of(List.of(D, B1, 6L, B1 + 1500, B1 + 7000, 1L)), gaps(then(late, born(ddeath(D, 6, B1 + 7000), 7))).stream().filter(g -> ((List<?>) g).get(0).equals(D)).toList());
        assertEquals(List.of(List.of(D, B1, 4L, B1 + 1500, B1 + 3000, 0L)), gaps(then(late, nbirth(E, 1, B2 + 5000))).stream().filter(g -> ((List<?>) g).get(0).equals(D)).toList());
        List<Frame> other = cat(before, f(born(device("DDATA", E, D2, 4, B1 + 4000, scan(B1 + 1500)), 7)));   // of D2, which is back
        assertEquals(List.of(List.of(D, B1, 6L, B1 + 1500, B1 + 7000, 1L)), gaps(then(other, born(ddeath(D, 6, B1 + 7000), 7))).stream().filter(g -> ((List<?>) g).get(0).equals(D)).toList());
        assertEquals(List.of(List.of(D2, B2, 1L, B2 + 1000, B2 + 1000, 0L)), gaps(then(other, nbirth(E, 1, B2 + 5000))).stream().filter(g -> ((List<?>) g).get(0).equals(D2)).toList());
        // a device that is back is not of that birth any more
        assertEquals(List.of(), gaps(then(cat(onlyD2Back(), f(born(dbirth(E, D, 2, B2 + 1500), 8), ddata(E, D2, 0, B2 + 2000))), born(ddeath(D, 4, B1 + 7000), 7))));
    }

    @Test
    void aRefusedMessageOfTheOpenBirthShowsWhatIsMissingToo() {
        String other = "site:line2:station9";
        for (Frame x : f(born(ddeath(other, 6, B1 + 6000), 7), born(dbirth(E, other, 6, B1 + 6000), 7), born(ddata(E, other, 6, B1 + 6000), 7)))
            assertEquals(List.of(3L, 3L), gaps(then(cat(signalled(), f(x)), nbirth(E, 1, B2))).stream().map(g -> ((List<?>) g).get(5)).toList());
    }

    @Test
    void theNextDeathNamesADeviceThatWasRefusedAfterTheSignal() {
        String other = "site:line2:station9";
        List<Emitted> out = then(cat(signalled(), f(born(ddata(E, other, 6, B1 + 6000), 7))), ndeath(E, 0, B2 + 9000));
        assertEquals(List.of(6L), kind(out, "session-ambiguous").stream().filter(x -> x.device().equals(other)).map(Emitted.SessionEvent::atSeq).toList());
    }

    @Test
    void aBirthOvertakenBeforeTheBridgeLostTheBrokerKeepsItsLateRecords() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, cat(seven(), f(born(ddata(E, D2, 2, B2 + 9000), 8))));
        core.connectionLost();
        List<Emitted> out = feed(core, f(born(ddata(E, D, 5, B1 + 5000), 7)));
        assertEquals(List.of(5L), seqs(out));
        assertEquals(List.of(), events(out));
    }

    @Test
    void theOwnTimeOfADeviceIsInTheGapBeforeAMovedEventAfterTheBrokerWasLost() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, f(nbirth(E, 0, B1), device("DBIRTH", E, D, 1, B1 + 100, scan(B1 - 800)), device("DBIRTH", E, D2, 2, B1 + 100, scan(B1 - 700))));
        core.connectionLost();
        List<Emitted> out = feed(core, f(ddata(E, D, 3, B1 + 200), ndeath(E, 0, B1 + 300)));
        assertEquals(List.of(List.of(D, B1, 1L, B1 - 800, B1 + 1, 0L)), gaps(out));
    }

    @Test
    void aMessageOfTheOpenBirthAfterTheSignalMovesTheLimitOfItsEnd() {
        List<Frame> fast = f(born(nbirth(E, 0, B1), 7), born(device("DBIRTH", E, D, 1, B1 + 100, scan(B1 + 600_000)), 7), ddata(E, D, 0, B2 + 1000));
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, fast);
        core.accept(born(ahead(D, 2, B1 + 300, 600_000), 7));
        assertEquals(List.of(down(D, B1, 1, B1 + 300)), downs(core.connectionLost()));
        // the death of another device counts too
        BridgeCore death = new BridgeCore(Map.of());
        feed(death, cat(fast.subList(0, 2), f(born(device("DBIRTH", E, D2, 2, B1 + 150, scan(null)), 7), ddata(E, D, 0, B2 + 1000), born(ddeath(D2, 3, B1 + 400), 7))));
        assertEquals(List.of(down(D, B1, 1, B1 + 400)), downs(death.connectionLost()));
    }

    @Test
    void theTimeOfADeviceBeforeTheEndOfItsConnectionIsAGapWhenTheBrokerIsLostAfterTheSignal() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 9000), ddata(E, D, 0, B2 + 1000)));
        List<Emitted> out = core.connectionLost();
        assertEquals(List.of(down(D, B1, 1, B1 + 9000), down(D2, B1, 2, B1 + 9000)), downs(out));
        assertEquals(List.of(List.of(D, B1, 1L, B1 + 1000, B1 + 9000, 0L), List.of(D2, B1, 2L, B1 + 9000, B1 + 9000, 0L)), gaps(out));
    }

    @Test
    void aLateRecordOfAnEarlierBirthShowsWhatIsMissingBeforeIt() {
        List<Frame> before = cat(seven(), f(ncmdRebirth(E, B2)), eight());
        List<Emitted> out = then(before, born(ddata(E, D, 5, B1 + 5000), 7), born(ddata(E, D, 4, B1 + 4000), 7), born(ddata(E, D, 6, B1 + 6000), 7), born(ddata(E, D2, 9, B1 + 9000), 7));
        assertEquals(List.of(List.of(D, B1, 5L, B1 + 1000, B1 + 5000, 2L), List.of(D2, B1, 5L, B1 + 1000, B1 + 5000, 2L),
            List.of(D, B1, 9L, B1 + 6000, B1 + 9000, 2L), List.of(D2, B1, 9L, B1 + 6000, B1 + 9000, 2L)), gaps(out));
        assertEquals(List.of(5L, 4L, 6L, 9L), seqs(out));
        // a second death and a message of a device not known show it as well
        assertEquals(List.of(List.of(D2, B1, 6L, B1 + 3000, B1 + 6000, 2L)), gaps(then(before, born(ddeath(D, 3, B1 + 3000), 7), born(ddeath(D, 6, B1 + 6000), 7))));
        for (Frame x : f(born(ddata(E, "site:line2:station9", 6, B1 + 6000), 7), born(ddeath("site:line2:station9", 6, B1 + 6000), 7)))
            assertEquals(List.of(List.of(D, B1, 6L, B1 + 1000, B1 + 6000, 3L), List.of(D2, B1, 6L, B1 + 1000, B1 + 6000, 3L)), gaps(then(before, x)));
        // one without a time leaves the gap to the next that has one
        List<Emitted> waits = then(before, born(timeless(D, 5, B1 + 5000), 7), born(ddata(E, D, 6, B1 + 6000), 7));
        assertTrue(gaps(waits).contains(List.of(D, B1, 6L, B1 + 1000, B1 + 6000, 3L)) && gaps(waits).size() == 2, gaps(waits).toString());
        // a device that a DDEATH ended has nothing more to lose
        List<Emitted> dead = then(cat(seven(), f(born(ddeath(D, 3, B1 + 3000), 7), ncmdRebirth(E, B2)), eight()), born(ddata(E, D2, 6, B1 + 6000), 7));
        assertEquals(List.of(List.of(D2, B1, 6L, B1 + 1000, B1 + 6000, 2L)), gaps(dead));
    }

    @Test
    void aRecordThatTwoBirthsOvertookGoesToItsOwn() {
        List<Frame> before = cat(seven(), f(ncmdRebirth(E, B2)), eight(), f(ncmdRebirth(E, B2 + 50_000), born(nbirth(E, 0, B2 + 50_001), 9), born(dbirth(E, D, 1, B2 + 51_000), 9)));
        List<Emitted> out = then(before, born(ddata(E, D, 3, B1 + 3000), 7), born(ddeath(D, 4, B1 + 4000), 7), born(ddeath(D2, 5, B1 + 5000), 7));
        assertEquals(List.of(3L), seqs(out));
        assertEquals(List.of(down(D, B1, 4, B1 + 4000), down(D2, B1, 5, B1 + 5000)), downs(out));
        assertEquals(List.of(), reasons(out));
        List<Emitted> end = then(cat(before, f(born(ddeath(D, 4, B1 + 4000), 7), born(ddeath(D2, 5, B1 + 5000), 7))), ndeath(E, 0, B2 + 90_000));
        assertEquals(List.of(down(D, B2 + 50_001, 1, B2 + 51_000), down(D2, B2, 2, B2 + 1000)).size(), downs(end).size(), "both are up in a later birth");
    }

    @Test
    void dataOfAnotherStreamIsCounted() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, cat(seven(), f(born(ddata(E, D, 3, B1 + 3000), 7), ddata(E, D, 4, B1 + 4000))));
        assertEquals(0, core.otherStreams());
        assertEquals(List.of(5L), seqs(feed(core, f(born(ddata(E, D, 5, B1 + 5000), S2, 1)))));
        assertEquals(1, core.otherStreams());
        feed(core, f(born(ddeath(D, 9, B1 + 9000), 7), born(ddata(E, D, 8, B1 + 8000), S2, 1)));
        assertEquals(2, core.otherStreams(), "a late one of a dead device too");
    }

    /** Data whose source clock runs {@code ahead} ms before Muninn's. */
    private static Frame ahead(String device, long seq, long ts, long ahead) { return device("DDATA", E, device, seq, ts, scan(ts + ahead)); }
    private static List<Object> detectedTimes(List<Emitted> out) {
        return kind(out, "session-ambiguous").stream().map(x -> (Object) List.of(x.device(), x.birthPublishTs(), x.payload().get("detectedEventTime"))).toList();
    }

    @Test
    void anEndStartsNoLaterThanTheLastMessageOfItsConnection() {
        List<Frame> before = f(nbirth(E, 0, B1), device("DBIRTH", E, D, 1, B1 + 100, scan(B1 + 100)), ahead(D, 2, B1 + 3000, 600_000), ahead(D, 3, B1 + 2000, 600_000));
        assertEquals(List.of(down(D, B1, 3, B1 + 3000)), downs(then(before, ndeath(E, 0, B1 + 9000))), "nor after the death's own time");
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, before);
        core.accept(ncmdRebirth(E, B1 + 8000));
        assertEquals(List.of(down(D, B1, 3, B1 + 3000)), downs(core.connectionLost()));
        assertEquals(List.of(List.of(D, B1, B1 + 3000)), detectedTimes(then(before, ndeath(E, 9, B1 + 9000))));
        assertEquals(List.of(List.of(D, B1, B1 + 2500)), detectedTimes(then(before, nbirth(E, 0, B1 + 2500))), "nor after the birth that ends it");
        // the times of messages of a birth that was not seen are not of this connection
        assertEquals(List.of(List.of(D, B1, B1 + 3000)), detectedTimes(then(cat(before, f(ahead(D, 0, B1 + 50_000, 600_000), ahead(D, 1, B1 + 51_000, 600_000))), nbirth(E, 1, B1 + 60_000))));
        // a source clock that is behind changes nothing
        assertEquals(List.of(down(D, B1, 2, B1 + 1000)), downs(then(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 100), ahead(D, 2, B1 + 3000, -2000)), ndeath(E, 0, B1 + 9000))));
    }

    @Test
    void everyMessageOfTheConnectionCountsForItsLastTime() {
        List<Frame> before = f(nbirth(E, 0, B1), device("DBIRTH", E, D, 1, B1 + 100, scan(B1 + 600_000)));
        assertEquals(List.of(down(D, B1, 1, B1 + 100)), downs(then(before, ndeath(E, 0, B1 + 9000))));
        assertEquals(List.of(down(D, B1, 1, B1 + 700)), downs(then(cat(before, f(device("DBIRTH", E, D2, 2, B1 + 700, scan(null)), ddeath(D2, 3, B1 + 400))), ndeath(E, 0, B1 + 9000))).stream()
            .filter(x -> ((List<?>) x).get(0).equals(D)).toList());
        assertEquals(List.of(down(D, B1, 1, B1 + 800)), downs(then(cat(before, f(device("DBIRTH", E, D2, 2, B1 + 700, scan(null)), ddeath(D2, 3, B1 + 800))), ndeath(E, 0, B1 + 9000))).stream()
            .filter(x -> ((List<?>) x).get(0).equals(D)).toList());
        assertEquals(List.of(down(D, B2, 1, B2)), downs(then(cat(before, f(ncmdRebirth(E, B2), nbirth(E, 0, B2), device("DBIRTH", E, D, 1, B2 - 10, scan(B2 + 600_000)))), ndeath(E, 0, B2 + 9000))));
    }

    @Test
    void aBirthAfterAMissingOneEndsTheOldConnection() {
        List<Frame> before = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 2000), timeless(D, 5, B1 + 3000), ddata(E, D, 0, B2 + 3000));
        for (long bdSeq : new long[]{0, 1}) {
            BridgeCore core = new BridgeCore(Map.of());
            feed(core, before);
            List<Emitted> out = core.accept(nbirth(E, bdSeq, B2));
            assertEquals(List.of(List.of(D, B1, B1 + 2000), List.of(D2, B1, B1 + 2000)), detectedTimes(out));
            assertEquals(List.of(List.of(D, B1, 5L, B1 + 2000, B2, 2L), List.of(D2, B1, 5L, B1 + 2000, B2, 2L), List.of(D, B1, 5L, B1 + 1000, B1 + 2000, 0L), List.of(D2, B1, 2L, B1 + 2000, B1 + 2000, 0L)), gaps(out),
                "the gap that waited is written once, and the time of each device from its own last observation to the event");
            assertEquals(java.util.Set.of("detectedEventTime", "rawPublishTs", "bdSeq", "payloadDigest"), kind(out, "session-ambiguous").get(0).payload().keySet());
            assertEquals(List.of(), reasons(out));
            List<Emitted> later = new ArrayList<>(core.accept(dbirth(E, D, 1, B2 + 1000)));
            // its own death, if it still comes, ends nothing of the new connection
            later.addAll(core.accept(ndeath(E, 0, B1 - 10)));
            assertEquals(List.of(), downs(later));
            if (bdSeq == 1) {
                assertEquals(List.of(), kind(later, "session-ambiguous"));
                assertEquals(List.of("repeat-death"), reasons(later));
            }
            assertEquals(List.of(down(D, B2, 1, B2 + 1000)), downs(core.accept(ndeath(E, bdSeq, B2 + 9000))));
        }
    }

    @Test
    void aRepeatedEndStaysOnRecordBesideANewOne() {
        List<Frame> before = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 2000), ndeath(E, 9, B1 + 2500), ddata(E, D2, 3, B1 + 3000));
        List<Emitted> out = then(before, nbirth(E, 0, B2));
        assertEquals(List.of(List.of(D2, B1, B1 + 3000)), detectedTimes(out));
        assertEquals(List.of("repeat-death"), reasons(out));
    }

    @Test
    void theUnknownIntervalOfAnUnseenBirthIsNotClosedByTheBirthBeforeIt() {
        // the source clock is 10 s behind: the last observation is before the birth it came under
        List<Frame> before = f(nbirth(E, 0, B1), device("DBIRTH", E, D, 1, B1 + 100, scan(B1 - 9900)), ahead(D, 0, B2 + 3000, -10_000));
        List<Emitted> out = then(before, ndeath(E, 0, B1 - 10));
        assertEquals(List.of(List.of(D, B1, 1L, B1 - 9900, B1 + 1, 0L)), gaps(out), "what the later start leaves out");
        Emitted.SessionEvent a = kind(out, "session-ambiguous").get(0);
        assertNull(a.birthPublishTs());
        assertEquals(B1 + 1, a.payload().get("detectedEventTime"));
        // also of a device that has ended since
        List<Emitted> ended = then(cat(before.subList(0, 2), f(ddeath(D, 2, B1 + 200), ahead(D2, 0, B2 + 2900, -10_000), ahead(D, 1, B2 + 3000, -10_000))), ndeath(E, 0, B1 - 10));
        assertEquals(List.of(List.of(D, B1, 2L, B1 - 9900, B1 + 1, 0L)), gaps(ended));
        // also when more births came since than the bridge holds
        List<Frame> since = new ArrayList<>(before.subList(0, 2));
        since.addAll(f(ddeath(D, 2, B1 + 200), ndeath(E, 0, B1 + 300)));
        for (int i = 1; i < 5; i++) since.addAll(f(nbirth(E, i, B1 + i * 1000), ndeath(E, i, B1 + i * 1000 + 100)));
        List<Emitted> old = then(cat(since, f(nbirth(E, 5, B1 + 5000), ahead(D, 0, B1 + 5100, -20_000))), ndeath(E, 5, B1 + 5200));
        assertEquals(List.of(List.of(D, B1, 2L, B1 - 9900, B1 + 1, 0L)), gaps(old));
        assertEquals(B1 + 1, kind(old, "session-ambiguous").get(0).payload().get("detectedEventTime"));
        // a device that never came up has no session-up that could close it
        List<Emitted> stranger = then(cat(before, f(ahead(D2, 1, B2 + 3100, -10_000))), ndeath(E, 0, B1 - 10));
        assertEquals(List.of(B1 + 1, B1 - 9900), kind(stranger, "session-ambiguous").stream().map(x -> x.payload().get("detectedEventTime")).toList());
        List<Emitted> usual = then(f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), ddata(E, D, 0, B2 + 3000)), ndeath(E, 0, B1 - 10));
        assertEquals(List.of(List.of(D, B1, 1L, B1 + 1000, B1 + 1000, 0L)), gaps(usual));
        // an observation of the connection before is the start of what the moved event leaves out
        List<Emitted> blind = then(f(nbirth(E, 0, B1), device("DBIRTH", E, D, 1, B1 + 100, scan(B1 - 9000)), ndeath(E, 0, B1 + 200), nbirth(E, 1, B2), device("DBIRTH", E, D, 1, B2 + 100, scan(null)),
            timeless(D, 0, B2 + 200)), ndeath(E, 1, B2 - 10));
        assertEquals(List.of(List.of(D, B2, 1L, B1 - 9000, B2 + 1, 0L)), gaps(blind));
        assertEquals(B1 + 1000, kind(usual, "session-ambiguous").get(0).payload().get("detectedEventTime"));
    }

    @Test
    void aBirthAfterAMissingOneIsNotRefusedWhenNoDeviceIsLeft() {
        List<Frame> before = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), ddeath(D, 2, B1 + 2000), ddata(E, D2, 0, B2 + 3000));
        assertEquals(List.of(), then(before, nbirth(E, 1, B2)));
    }

    @Test
    void theBridgeLosingTheBrokerEndsAConnectionWhoseNextBirthIsMissing() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), dbirth(E, D2, 2, B1 + 2000), ddata(E, D, 0, B2 + 3000)));
        List<Emitted> lost = core.connectionLost();
        assertEquals(List.of(down(D, B1, 1, B1 + 2000), down(D2, B1, 2, B1 + 2000)), downs(lost));
        assertEquals(List.of(), core.connectionLost(), "once");
        List<Emitted> death = core.accept(ndeath(E, 0, B1 - 10));
        assertEquals(List.of(D), kind(death, "session-ambiguous").stream().map(Emitted.SessionEvent::device).toList(), "only the device the unseen birth's data named");
    }

    @Test
    void aGapThatWaitsIsWrittenWithTheEnd() {
        BridgeCore core = new BridgeCore(Map.of());
        feed(core, f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), timeless(D, 4, B1 + 3000)));
        List<Emitted> lost = core.connectionLost();
        assertEquals(List.of(down(D, B1, 4, B1 + 1000)), downs(lost));
        assertEquals(List.of(List.of(D, B1, 4L, B1 + 1000, B1 + 1000, 2L)), gaps(lost), "a birth of that millisecond leaves nothing of the end");
        // a source clock that runs ahead: the end starts earlier, and the next birth may close it before the gap's own start
        List<Frame> fast = f(nbirth(E, 0, B1), device("DBIRTH", E, D, 1, B1 + 100, scan(B1 + 900)), device("DDATA", E, D, 3, B1 + 200, scan(null)));
        BridgeCore ahead = new BridgeCore(Map.of());
        feed(ahead, fast);
        for (List<Emitted> end : List.of(then(fast, ndeath(E, 0, B1 + 300)), ahead.connectionLost())) {
            assertEquals(List.of(down(D, B1, 3, B1 + 200)), downs(end));
            assertEquals(List.of(List.of(D, B1, 3L, B1 + 900, B1 + 200, 1L)), gaps(end));
        }
    }

    @Test
    void onlyABirthAfterAMissingOneSettlesTheDeathOfTheOldConnection() {
        List<Frame> before = f(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), nbirth(E, 0, B2), dbirth(E, D, 1, B2 + 1000), ndeath(E, 0, B2 + 2000), nbirth(E, 1, B2 + 60_000), dbirth(E, D, 1, B2 + 61_000));
        List<Emitted> out = then(before, ndeath(E, 0, B1 - 10));
        assertEquals(1, kind(out, "session-ambiguous").size(), "as before");
        assertEquals(List.of(), reasons(out));
    }
}
