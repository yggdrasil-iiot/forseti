package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.BridgeCoreTest.*;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.eclipse.tahu.protobuf.SparkplugBProto;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.input.Inputs;

/** The wire carries a timestamp and a seq as uint64, the readers accept 0..2^53-1. An integer beyond that is read as absent, so one bad
 *  frame is dead-lettered (or one member loses its time) and never ends the bridge run. */
class WireIntegersTest {
    /** 2^53, the largest signed long, and 2^64-1 as Java reads it. */
    static final String TOO_LARGE = "9007199254740992", LONG_MAX = "9223372036854775807", UINT64_MAX = "-1";

    static Frame edit(Frame f, Consumer<SparkplugBProto.Payload.Builder> change) {
        try {
            SparkplugBProto.Payload.Builder b = SparkplugBProto.Payload.parseFrom(f.payload()).toBuilder();
            change.accept(b);
            return new Frame(f.topic(), b.build().toByteArray(), f.receivedAt());
        } catch (Exception e) { throw new IllegalStateException(e); }
    }

    /** What the bridge writes for the frames, every record encoded as the sink gets it and accepted by the core's reader. */
    static List<Emitted> run(BridgeCore core, Frame... frames) {
        List<Emitted> out = new ArrayList<>();
        for (Frame f : frames) for (Emitted e : core.accept(f)) {
            Records.Out r = Records.encode(e, Records.Topics.DEFAULT);
            if (!(e instanceof Emitted.DeadLetter)) {
                InputParser.Read read = InputParser.read(new Inputs.Origin(r.topic(), 0, 0), r.key(), r.value());
                assertFalse(read.rejected(), () -> read.check() + ": " + Records.utf8(r.value()));
            }
            out.add(e);
        }
        return out;
    }
    static BridgeCore born() {
        BridgeCore c = new BridgeCore(Map.of());
        run(c, nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000));
        return c;
    }
    static void deadLettered(List<Emitted> out, Frame f) {
        assertEquals(1, out.size(), out.toString());
        Emitted.DeadLetter d = (Emitted.DeadLetter) out.get(0);
        assertEquals("malformed", d.reason());
        assertArrayEquals(f.payload(), d.raw());
    }

    @ParameterizedTest @ValueSource(strings = {TOO_LARGE, LONG_MAX, UINT64_MAX})
    void aDataMessageWithAnUnusablePublishTimeIsDeadLetteredAndTheNextOneIsWritten(String v) {
        BridgeCore c = born();
        Frame bad = edit(ddata(E, D, 2, B1 + 2000), b -> b.setTimestamp(Long.parseLong(v)));
        deadLettered(run(c, bad), bad);
        List<Emitted> next = run(c, ddata(E, D, 3, B1 + 3000));
        assertEquals(3, only(next, Emitted.ProcessMessage.class).get(0).seq());
        assertEquals(1L, kind(next, "seq-gap").payload().get("missing"), "the refused message is on record as a gap, as one without a timestamp is");
    }

    @ParameterizedTest @ValueSource(strings = {TOO_LARGE, LONG_MAX, UINT64_MAX})
    void aMessageWithAnUnusableSeqIsDeadLettered(String v) {
        BridgeCore c = born();
        Frame data = edit(ddata(E, D, 2, B1 + 2000), b -> b.setSeq(Long.parseLong(v)));
        deadLettered(run(c, data), data);
        Frame birth = edit(dbirth(E, "Line2/Other", 2, B1 + 2000), b -> b.setSeq(Long.parseLong(v)));
        deadLettered(run(c, birth), birth);
        assertEquals(1, only(run(c, ddata(E, D, 2, B1 + 3000)), Emitted.ProcessMessage.class).size());
    }

    @ParameterizedTest @ValueSource(strings = {TOO_LARGE, LONG_MAX, UINT64_MAX})
    void aBirthOrDeathWithAnUnusableTimestampIsDeadLettered(String v) {
        BridgeCore c = new BridgeCore(Map.of());
        Frame birth = edit(nbirth(E, 0, B1), b -> b.setTimestamp(Long.parseLong(v)));
        deadLettered(run(c, birth), birth);
        assertEquals("birthless", ((Emitted.DeadLetter) run(c, dbirth(E, D, 1, B1 + 1000)).get(0)).reason());
        c = born();
        Frame death = edit(ndeath(E, 0, B1 + 5000), b -> b.setTimestamp(Long.parseLong(v)));
        deadLettered(run(c, death), death);
        assertEquals(1, only(run(c, ddata(E, D, 2, B1 + 6000)), Emitted.ProcessMessage.class).size(), "the session stays open");
    }

    @ParameterizedTest @ValueSource(strings = {TOO_LARGE, LONG_MAX, UINT64_MAX})
    void aMemberWithAnUnusableSourceTimeLosesOnlyThatTime(String v) {
        Frame f = edit(ddata(E, D, 2, B1 + 2000), b -> b.getMetricsBuilder(0).setTimestamp(Long.parseLong(v)));
        Emitted.ProcessMessage m = only(run(born(), f), Emitted.ProcessMessage.class).get(0);
        assertNull(m.members().get(0).sourceTs());
        assertEquals(true, m.members().get(0).value());
        assertEquals(B1 + 2000, m.members().get(1).sourceTs());
        JsonNode members = json(Records.message(m)).get("members");
        assertFalse(members.get(0).has("sourceTs"));
        assertEquals(B1 + 2000, members.get(1).get("sourceTs").longValue());
    }

    @Test
    void theLargestIntegerTheReadersAcceptIsKept() {
        long max = Records.MAX_SAFE;
        Frame f = edit(ddata(E, D, 2, B1 + 2000), b -> { b.setTimestamp(max); b.getMetricsBuilder(0).setTimestamp(max); b.getMetricsBuilder(1).setTimestamp(0); });
        Emitted.ProcessMessage m = only(run(born(), f), Emitted.ProcessMessage.class).get(0);
        assertEquals(max, m.publishTs());
        assertEquals(max, m.members().get(0).sourceTs());
        assertEquals(0L, m.members().get(1).sourceTs());
    }
}
