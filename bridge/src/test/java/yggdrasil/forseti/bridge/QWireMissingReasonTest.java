package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.BridgeCoreTest.feed;
import static yggdrasil.forseti.bridge.BridgeCoreTest.only;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import java.util.ArrayList;
import java.util.List;
import org.eclipse.tahu.protobuf.SparkplugBProto.Payload;
import org.junit.jupiter.api.Test;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.input.Inputs;

/** The forseti bridge as a consumer of Muninn's Q-wire v1 contract (docs/contracts/upstream/q-wire.md, pinned in pins.json there).
 *  Its Consumers table asks the bridge to carry {@code missing_reason} into the record it writes for a member flagged null on the wire.
 *
 *  <p>The payloads are built here from the contract's text, with the Sparkplug B protobuf directly and no code of the producer: a metric
 *  with the member's name and declared datatype, {@code is_null = true} and no value (W1), the String property {@code missing_reason}
 *  (W2), and only the status and timestamps that were received (W3, W4). One case per row of the missing-reasons table, a reason the
 *  table does not list (kept as the raw string), a null metric without a reason, a normal metric and a {@code Bad} metric with a value. */
class QWireMissingReasonTest {
    static final long BAD = 0x80000000L;
    // Sparkplug B datatype codes (spec, DataType enum).
    static final int INT32 = 3, UINT32 = 7, UINT64 = 8, DOUBLE = 10, BOOLEAN = 11, STRING = 12;

    /** One metric as the contract describes it: {@code reason} null means no {@code missing_reason}; {@code status}, {@code sourceTs}
     *  and {@code serverTs} null mean not received, so the metric carries none of them (and no {@code Quality} without a status). */
    static Payload.Metric metric(String name, int datatype, Object value, String reason, Long status, Long sourceTs, Long serverTs) {
        Payload.Metric.Builder m = Payload.Metric.newBuilder().setName(name).setDatatype(datatype);
        if (sourceTs != null) m.setTimestamp(sourceTs);
        if (value == null) m.setIsNull(true);
        else if (value instanceof Double d) m.setDoubleValue(d);
        else if (value instanceof Boolean b) m.setBooleanValue(b);
        else if (value instanceof Integer i) m.setIntValue(i);
        else if (value instanceof String s) m.setStringValue(s);
        else throw new IllegalArgumentException(value.toString());
        Payload.PropertySet.Builder ps = Payload.PropertySet.newBuilder();
        if (status != null) {
            // v0 rule: Bad severity is BAD (0); this test only uses Good (0) and Bad, so GOOD is 192.
            long quality = (status & 0xC0000000L) == BAD ? 0 : 192;
            ps.addKeys(SparkplugPayloads.QUALITY).addValues(Payload.PropertyValue.newBuilder().setType(INT32).setIntValue((int) quality));
            ps.addKeys(SparkplugPayloads.UA_STATUSCODE).addValues(Payload.PropertyValue.newBuilder().setType(UINT32).setLongValue(status));
        }
        if (serverTs != null)
            ps.addKeys(SparkplugPayloads.UA_SERVER_TIMESTAMP).addValues(Payload.PropertyValue.newBuilder().setType(UINT64).setLongValue(serverTs));
        if (reason != null)
            ps.addKeys(SparkplugPayloads.MISSING_REASON).addValues(Payload.PropertyValue.newBuilder().setType(STRING).setStringValue(reason));
        if (ps.getKeysCount() > 0) m.setProperties(ps);
        return m.build();
    }

    static Frame ddataOf(long seq, long publishTs, List<Payload.Metric> metrics) {
        Payload.Builder p = Payload.newBuilder().setTimestamp(publishTs).setSeq(seq);
        for (Payload.Metric m : metrics) p.addMetrics(m);
        return new Frame(topic("DDATA", E, D), p.build().toByteArray(), publishTs + 7);
    }

    static List<Emitted.ProcessMessage> run(List<Frame> data) {
        List<Frame> frames = new ArrayList<>(List.of(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000)));
        frames.addAll(data);
        List<Emitted> out = feed(frames);
        assertEquals(List.of(), only(out, Emitted.DeadLetter.class), "no dead-letter");
        return only(out, Emitted.ProcessMessage.class);
    }

    static final long T = B1 + 2000;

    /** Every case of the contract in one DDATA, in this order. */
    static List<Payload.Metric> cases() {
        return List.of(
            metric("ReadFailed", DOUBLE, null, "read-failed", null, null, null),
            metric("ReadTimeout", INT32, null, "read-timeout", null, null, null),
            metric("StatusAbsent", BOOLEAN, null, "status-absent", null, T, T + 3),
            metric("ValueAbsent", DOUBLE, null, "value-absent", BAD, T, T + 3),        // the W4 example: a Bad read with no value
            metric("TypeMismatch", INT32, null, "type-mismatch", 0L, T, T + 3),
            metric("Unplugged", STRING, null, "sensor-unplugged", null, T, null),      // not in the table: missing, raw string kept
            metric("NoReason", DOUBLE, null, null, BAD, T, null),                      // a null metric of a v0 producer
            metric("Normal", DOUBLE, 12.5, null, 0L, T, T + 3),
            metric("BadWithValue", DOUBLE, 7.25, null, BAD, T, T + 3));
    }

    static final String EXPECTED_MEMBERS = "["
        + "{\"metric\":\"ReadFailed\",\"value\":null,\"missingReason\":\"read-failed\"},"
        + "{\"metric\":\"ReadTimeout\",\"value\":null,\"missingReason\":\"read-timeout\"},"
        + "{\"metric\":\"StatusAbsent\",\"value\":null,\"sourceTs\":" + T + ",\"serverTs\":" + (T + 3) + ",\"missingReason\":\"status-absent\"},"
        + "{\"metric\":\"ValueAbsent\",\"value\":null,\"uaStatusCode\":2147483648,\"quality\":0,\"sourceTs\":" + T + ",\"serverTs\":" + (T + 3) + ",\"missingReason\":\"value-absent\"},"
        + "{\"metric\":\"TypeMismatch\",\"value\":null,\"uaStatusCode\":0,\"quality\":192,\"sourceTs\":" + T + ",\"serverTs\":" + (T + 3) + ",\"missingReason\":\"type-mismatch\"},"
        + "{\"metric\":\"Unplugged\",\"value\":null,\"sourceTs\":" + T + ",\"missingReason\":\"sensor-unplugged\"},"
        + "{\"metric\":\"NoReason\",\"value\":null,\"uaStatusCode\":2147483648,\"quality\":0,\"sourceTs\":" + T + "},"
        + "{\"metric\":\"Normal\",\"value\":12.5,\"uaStatusCode\":0,\"quality\":192,\"sourceTs\":" + T + ",\"serverTs\":" + (T + 3) + "},"
        + "{\"metric\":\"BadWithValue\",\"value\":7.25,\"uaStatusCode\":2147483648,\"quality\":0,\"sourceTs\":" + T + ",\"serverTs\":" + (T + 3) + "}"
        + "]";

    @Test
    void eachMissingReasonOfTheContractReachesTheMemberAndNothingIsSynthesised() {
        Emitted.ProcessMessage m = run(List.of(ddataOf(2, T + 50, cases()))).get(0);
        assertEquals(List.of(
            new Emitted.Member("ReadFailed", null, null, null, null, null, "read-failed"),
            new Emitted.Member("ReadTimeout", null, null, null, null, null, "read-timeout"),
            new Emitted.Member("StatusAbsent", null, null, null, T, T + 3, "status-absent"),
            new Emitted.Member("ValueAbsent", null, BAD, 0L, T, T + 3, "value-absent"),
            new Emitted.Member("TypeMismatch", null, 0L, 192L, T, T + 3, "type-mismatch"),
            new Emitted.Member("Unplugged", null, null, null, T, null, "sensor-unplugged"),
            new Emitted.Member("NoReason", null, BAD, 0L, T, null),
            new Emitted.Member("Normal", 12.5, 0L, 192L, T, T + 3),
            new Emitted.Member("BadWithValue", 7.25, BAD, 0L, T, T + 3)), m.members());
        String json = Records.utf8(Records.message(m));
        assertTrue(json.endsWith(",\"members\":" + EXPECTED_MEMBERS + "}"), json);
    }

    @Test
    void aMemberWithAValueIsWrittenExactlyAsBeforeQWireV1() {
        // The v0 record bytes of a normal and a Bad-with-value member: the same members built without a missing reason (the record of
        // every v0 capture) and written by the record encoder give the same bytes as the members decoded from the Q-wire payload.
        Emitted.ProcessMessage m = run(List.of(ddataOf(2, T + 50, cases()))).get(0);
        List<Emitted.Member> withValue = m.members().subList(7, 9);
        Emitted.ProcessMessage decoded = new Emitted.ProcessMessage(E, D, B1, 0, 2, T + 50, T + 57, DEF_SHA, withValue);
        Emitted.ProcessMessage v0 = new Emitted.ProcessMessage(E, D, B1, 0, 2, T + 50, T + 57, DEF_SHA, List.of(
            new Emitted.Member("Normal", 12.5, 0L, 192L, T, T + 3), new Emitted.Member("BadWithValue", 7.25, BAD, 0L, T, T + 3)));
        assertArrayEquals(Records.message(v0), Records.message(decoded));
        assertFalse(Records.utf8(Records.message(decoded)).contains("missingReason"));
    }

    @Test
    void aMissingReasonOnAMetricWithAValueIsNotWritten() {
        // W2 puts the property only on null metrics; a metric that has a value is a reading, and the bridge writes it as one.
        Emitted.ProcessMessage m = run(List.of(ddataOf(2, T + 50, List.of(metric("Torque", DOUBLE, 12.5, "read-failed", 0L, T, null))))).get(0);
        assertEquals(List.of(new Emitted.Member("Torque", 12.5, 0L, 192L, T, null)), m.members());
        assertFalse(Records.utf8(Records.message(m)).contains("missingReason"));
    }

    @Test
    void normalThenMissingThenNormalForOneKeyCarriesTheReasonOnlyOnTheMissingRecord() {
        // The W5 sequence. The bridge keeps no value per key: each DDATA is its own record, so the missing one carries null and its
        // reason, and the next normal one carries its own value and no reason. A key omitted from a DDATA gets no member at all.
        List<Emitted.ProcessMessage> ms = run(List.of(
            ddataOf(2, T + 50, List.of(metric("Torque", DOUBLE, 12.5, null, 0L, T, null), metric("Speed", DOUBLE, 3.0, null, 0L, T, null))),
            ddataOf(3, T + 1050, List.of(metric("Torque", DOUBLE, null, "read-timeout", null, null, null))),
            ddataOf(4, T + 2050, List.of(metric("Torque", DOUBLE, 13.0, null, 0L, T + 2000, null)))));
        assertEquals(3, ms.size());
        assertEquals(List.of(new Emitted.Member("Torque", 12.5, 0L, 192L, T, null), new Emitted.Member("Speed", 3.0, 0L, 192L, T, null)), ms.get(0).members());
        assertEquals(List.of(new Emitted.Member("Torque", null, null, null, null, null, "read-timeout")), ms.get(1).members());
        assertEquals(List.of(new Emitted.Member("Torque", 13.0, 0L, 192L, T + 2000, null)), ms.get(2).members());
        assertNull(ms.get(1).eventTime(), "a missing member with no source timestamp gives the message no event time");
    }

    @Test
    void theSourceOffsetStageKeepsTheMissingReason() {
        Emitted.ProcessMessage m = run(List.of(ddataOf(2, T + 50, cases()))).get(0);
        Emitted.ProcessMessage shifted = (Emitted.ProcessMessage) new SourceOffsetStage(30_000).apply(m, 0).get(0);
        assertEquals(m.members().stream().map(Emitted.Member::missingReason).toList(), shifted.members().stream().map(Emitted.Member::missingReason).toList());
        assertEquals(new Emitted.Member("StatusAbsent", null, null, null, T + 30_000, T + 3, "status-absent"), shifted.members().get(2));
    }

    @Test
    void aMemberCannotCarryBothAValueAndAMissingReason() {
        assertThrows(IllegalArgumentException.class, () -> new Emitted.Member("Torque", 12.5, 0L, 192L, T, null, "read-failed"));
    }

    @Test
    void theCoreReaderAcceptsTheRecordAndRejectsOnlyTheNullMembers() {
        // The bridge does not judge (W8); the core's reader keeps its rule for a null value: a member rejection, the others stay.
        Emitted.ProcessMessage m = run(List.of(ddataOf(2, T + 50, cases()))).get(0);
        Records.Out r = Records.encode(m, Records.Topics.DEFAULT);
        InputParser.Read read = InputParser.read(new Inputs.Origin(r.topic(), 0, 0), r.key(), r.value());
        assertFalse(read.rejected(), () -> "rejected (" + read.check() + "): " + Records.utf8(r.value()));
        Inputs.ProcessMessage p = (Inputs.ProcessMessage) read.record().parsed();
        assertEquals(List.of("ReadFailed:value", "ReadTimeout:value", "StatusAbsent:value", "ValueAbsent:value", "TypeMismatch:value",
            "Unplugged:value", "NoReason:value"), p.rejectedMembers().stream().map(x -> x.metric() + ":" + x.check()).toList());
        assertEquals(List.of("Normal", "BadWithValue"), p.members().stream().map(Inputs.Member::metric).toList());
        // owner decision 2026-12-17: the refusal carries the reason as written, and whether the contract lists it
        assertEquals(List.of("read-failed:true", "read-timeout:true", "status-absent:true", "value-absent:true", "type-mismatch:true",
            "sensor-unplugged:false", "null:false"), p.rejectedMembers().stream().map(x -> x.missingReason() + ":" + x.missingReasonKnown()).toList());
    }
}
