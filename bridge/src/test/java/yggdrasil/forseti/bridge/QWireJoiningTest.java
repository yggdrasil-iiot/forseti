package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.QWireSampleNumberTest.feed;
import static yggdrasil.forseti.bridge.QWireSampleNumberTest.of;
import static yggdrasil.forseti.bridge.SessionTableTest.B1;
import static yggdrasil.forseti.bridge.SessionTableTest.D;
import static yggdrasil.forseti.bridge.SessionTableTest.E;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder;
import org.eclipse.tahu.message.model.PropertyValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Muninn's joining results (docs/contracts/upstream/q-wire-event-v2.md, a draft) on the bridge's side. The payloads are built here from
 *  the shared cases with this module's own code. */
class QWireJoiningTest {
    static final ObjectMapper JSON = new ObjectMapper();
    static final Path UPSTREAM = ContractPinsTest.ROOT.resolve("docs/contracts/upstream");
    static final JsonNode CASES = read("q-wire-event-v2-cases.json");
    static final byte[] DEFINITION = CASES.get("governed_definition").textValue().getBytes(StandardCharsets.UTF_8);

    /** Malformed only against the definition or the intake table, which the engine checks: the bridge passes them on. */
    static final Set<String> FOR_THE_ENGINE = Set.of("result-lacks-a-member", "result-member-of-another-type", "result-missing-member-of-another-type",
        "lost-lacks-the-reason", "lost-reason-is-null", "entry-is-null", "rejected-time-of-another-type", "opened-hash-too-short",
        "opened-hash-in-capitals", "idle-with-a-reason", "rejected-lacks-an-optional-metric");

    static final Map<String, MetricDataType> TYPES = Map.of("Int32", MetricDataType.Int32, "Int64", MetricDataType.Int64, "UInt32", MetricDataType.UInt32,
        "UInt64", MetricDataType.UInt64, "Double", MetricDataType.Double, "Boolean", MetricDataType.Boolean, "String", MetricDataType.String);

    static JsonNode read(String file) {
        try { return JSON.readTree(UPSTREAM.resolve(file).toFile()); } catch (Exception e) { throw new IllegalStateException(e); }
    }

    static Object value(String type, JsonNode v) {
        return switch (type) {
            case "Int32" -> v.intValue();
            case "Int64", "UInt32" -> v.longValue();
            case "UInt64" -> new BigInteger(v.asText());
            case "Double" -> v.doubleValue();
            case "Boolean" -> v.booleanValue();
            default -> v.textValue();
        };
    }

    static List<Metric> metrics(JsonNode list) {
        try {
            List<Metric> out = new ArrayList<>();
            for (JsonNode m : list) {
                PropertySetBuilder props = new PropertySetBuilder();
                for (Map.Entry<String, JsonNode> p : m.path("properties").properties()) {
                    String t = p.getValue().get("type").textValue();
                    props.addProperty(p.getKey(), new PropertyValue<>(PropertyDataType.fromInteger(TYPES.get(t).toIntValue()), value(t, p.getValue().get("value"))));
                }
                String type = m.get("type").textValue();
                out.add(new MetricBuilder(m.get("name").textValue(), TYPES.get(type), m.hasNonNull("value") ? value(type, m.get("value")) : null)
                    .timestamp(m.has("timestamp") ? new Date(m.get("timestamp").longValue()) : null)
                    .isHistorical(m.path("is_historical").booleanValue() ? true : null)
                    .properties(props.createPropertySet()).createMetric());
            }
            return out;
        } catch (Exception e) { throw new IllegalStateException(e); }
    }

    static List<Metric> message(String id) {
        for (JsonNode m : CASES.get("messages")) if (id.equals(m.get("id").textValue())) return metrics(m.get("metrics"));
        throw new IllegalArgumentException(id);
    }
    static List<Metric> kind(List<Metric> l, String kind) {
        try { for (Metric m : l) m.getProperties().setProperty("record_kind", new PropertyValue<>(PropertyDataType.String, kind)); return l; }
        catch (Exception e) { throw new IllegalStateException(e); }
    }
    static List<Metric> at(List<Metric> l, long ts) { for (Metric m : l) m.setTimestamp(new Date(ts)); return l; }
    static List<Metric> join(List<Metric> a, List<Metric> b) { List<Metric> l = new ArrayList<>(a); l.addAll(b); return l; }

    static Frame data(long seq, List<Metric> metrics) { return device("DDATA", E, D, seq, B1 + 9000, metrics); }
    static BridgeCore core() { return new BridgeCore(Map.of(), Set.of(D)); }
    static BridgeCore born(BridgeCore core) {
        feed(core, nbirth(E, 0, B1, DEFINITION), device("DBIRTH", E, D, 1, B1, metrics(CASES.get("dbirth"))));
        return core;
    }
    static List<String> reasons(List<Emitted> l) { return of(Emitted.DeadLetter.class, l).stream().map(Emitted.DeadLetter::reason).toList(); }
    static JsonNode record(Emitted e) {
        try { return JSON.readTree(Records.encode(e, Records.Topics.DEFAULT).value()); } catch (Exception x) { throw new IllegalStateException(x); }
    }
    static JsonNode only(List<Emitted> l) { assertEquals(1, l.size(), l::toString); return record(l.get(0)); }

    @Test
    void theCasesBelongToThePinnedContract() {
        List<String> pinned = new ArrayList<>();
        for (JsonNode c : read("pins.json").get("contracts")) if (c.get("name").textValue().equals("q-wire-event-v2")) pinned.add(c.get("sha256").textValue());
        assertEquals(List.of(CASES.get("contract_sha256").textValue()), pinned);
    }

    @Test
    void everySharedMessageIsPassedOnOrRefusedAndTakesItsSeq() {
        BridgeCore core = born(core());
        long seq = 2;
        TreeSet<String> passedOn = new TreeSet<>();
        for (JsonNode m : CASES.get("messages")) {
            String id = m.get("id").textValue();
            List<Emitted> out = feed(core, data(seq++, metrics(m.get("metrics"))));
            assertEquals(1, out.size(), id + ": one record or one refusal, and no seq-gap");
            if (m.get("expect").textValue().equals("malformed") && !FOR_THE_ENGINE.contains(id)) {
                assertEquals(List.of("malformed-joining-record"), reasons(out), id);
                continue;
            }
            JsonNode r = record(out.get(0)), first = m.get("metrics").get(0), props = first.get("properties");
            assertEquals(GROUP, r.path("group").textValue(), id);
            assertEquals(props.get("record_kind").get("value"), r.get("recordKind"), id);
            assertEquals(props.get("sample_stream").get("value"), r.get("sampleStream"), id);
            assertEquals(props.get("sample_seq").get("value").longValue(), r.get("sampleSeq").longValue(), id);
            assertEquals(first.path("is_historical").booleanValue(), r.path("isHistorical").booleanValue(), id);
            int i = 0;
            for (JsonNode x : r.get("members")) {
                JsonNode w = m.get("metrics").get(i++);
                assertEquals(w.get("name"), x.get("metric"), id);
                assertEquals(w.get("type"), x.get("type"), id);
                assertEquals(w.get("timestamp"), x.get("sourceTs"), id);
                assertEquals(w.hasNonNull("value") ? w.get("value").asText() : "null", x.get("value").asText(), id);
                assertEquals(w.path("properties").path("missing_reason").path("value").asText(), x.path("missingReason").asText(), id);
            }
            assertEquals(m.get("metrics").size(), i, id);
            passedOn.add(id);
        }
        assertEquals(80, seq);
        assertTrue(passedOn.containsAll(FOR_THE_ENGINE));
        assertTrue(passedOn.containsAll(Set.of("unknown-record-kind", "unknown-entry")), "the engine records what it does not understand");
    }

    @Test
    void theRulesThatNeedAKnownKindOrEntryDoNotRefuseAnUnknownOne() {
        long t = B1 + 5000;
        List<Metric> mixed = at(join(message("result-complete"), message("idle")), t);
        for (Metric m : mixed) QWireSampleNumberTest.number(m, QWireSampleNumberTest.STREAM, 5L, null);
        assertEquals("future-kind", only(feed(born(core()), data(2, kind(mixed, "future-kind")))).get("recordKind").textValue());
        assertEquals(List.of("malformed-joining-record"), reasons(feed(born(core()), data(2, kind(mixed, "intake-coverage")))));
        assertEquals(List.of("malformed-joining-record"), reasons(feed(born(core()), data(2, kind(mixed, "joining-result")))));
        mixed.get(mixed.size() - 1).setValue("future-entry");
        assertEquals("intake-coverage", only(feed(born(core()), data(2, kind(mixed, "intake-coverage")))).get("recordKind").textValue());
    }

    @Test
    void aTimeOutsideTheRecordRangeAndAMessageWithoutMetricsAreRefused() {
        assertEquals(List.of("malformed-joining-record"), reasons(feed(born(core()), data(2, at(message("idle"), Records.MAX_SAFE + 1)))));
        assertEquals(List.of("malformed-joining-record"), reasons(feed(born(core()), data(2, List.of()))));
    }

    @Test
    void aRegisteredDeviceIsCheckedAlsoWhenItsBirthWasLostOrSaysNothing() {
        BridgeCore lost = core(), silent = core();
        feed(lost, nbirth(E, 0, B1, DEFINITION));
        feed(silent, nbirth(E, 0, B1, DEFINITION), dbirth(E, D, 1, B1));
        assertEquals(List.of("malformed-joining-record"), reasons(feed(lost, ddata(E, D, 2, B1 + 2000))));
        assertEquals(List.of("malformed-joining-record"), reasons(feed(silent, ddata(E, D, 2, B1 + 2000))));
    }

    @Test
    void recordsOfAnUnregisteredDeviceAreNotPassedOnAsSamples() {
        BridgeCore core = born(new BridgeCore(Map.of()));
        assertEquals(List.of("unregistered-joining-device"), reasons(feed(core, data(2, message("result-complete")))));
        // its DBIRTH said so, so a message without the kind is refused as well
        assertEquals(List.of("malformed-joining-record"), reasons(feed(core, data(3, message("numbered-without-record-kind")))));
        // no birth said so, but the message does
        BridgeCore plain = new BridgeCore(Map.of());
        feed(plain, nbirth(E, 0, B1, DEFINITION), dbirth(E, D, 1, B1));
        assertEquals(List.of("unregistered-joining-device"), reasons(feed(plain, data(2, message("result-complete")))));
        // a rebirth without the kind makes it a device with samples again
        List<Emitted> out = feed(core, ncmdRebirth(E, B1 + 10_000), nbirth(E, 0, B1 + 10_000, DEFINITION), dbirth(E, D, 1, B1 + 10_000), ddata(E, D, 2, B1 + 11_000));
        assertEquals(1, of(Emitted.ProcessMessage.class, out).size());
    }

    @Test
    void onlyAResultHasAnEventTime() {
        long t = B1 + 5000;
        BridgeCore core = born(core());
        feed(core, data(2, at(message("result-complete"), t)), data(3, at(message("idle"), t + 60_000)));
        // seq 4 is lost; the idle and the refused message after it do not bound the gap, the next result does
        assertEquals(List.of(), of(Emitted.SessionEvent.class, feed(core, data(5, at(message("idle"), t + 61_000)), data(6, at(message("unknown-record-kind"), t + 61_500)))));
        List<Emitted.SessionEvent> gap = of(Emitted.SessionEvent.class, feed(core, data(7, at(message("result-other-torque"), t + 1000))));
        assertEquals(1, gap.size());
        assertEquals(Map.of("from", t, "to", t + 1000, "missing", 1L), gap.get(0).payload());
        // before any result the session has only its birth
        Emitted.SessionEvent down = of(Emitted.SessionEvent.class, feed(born(core()), ndeath(E, 0, B1 + 20_000))).get(0);
        assertEquals(B1, down.payload().get("from"));
    }

    @Test
    void aSampleKeepsItsRecord() {
        BridgeCore core = new BridgeCore(Map.of(), Set.of("another"));
        feed(core, nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000));
        JsonNode r = only(feed(core, QWireSampleNumberTest.live(2, B1 + 2000, 1)));
        assertFalse(r.has("group") || r.has("recordKind") || r.get("members").get(0).has("type"), r::toString);
    }

    @Test
    void theSourceOffsetStageKeepsTheKind() {
        Emitted.ProcessMessage m = (Emitted.ProcessMessage) feed(born(core()), data(2, at(message("result-complete"), B1))).get(0);
        JsonNode r = record(m.withSourceOffset(5));
        assertEquals("joining-result", r.get("recordKind").textValue());
        assertEquals("String", r.get("members").get(0).get("type").textValue());
        assertEquals(B1 + 5, r.get("members").get(0).get("sourceTs").longValue());
    }

    @Test
    void theRegisteredDevicesAreAJsonArray(@TempDir Path dir) throws Exception {
        assertEquals(Set.of(), BridgeMain.joiningDevices(null));
        Path f = dir.resolve("joining.json");
        Files.writeString(f, "[\"" + D + "\"]");
        assertEquals(Set.of(D), BridgeMain.joiningDevices(f.toString()));
        for (String bad : List.of("[]", "{}", "[1]", "[\"\"]")) {
            Files.writeString(f, bad);
            assertThrows(IllegalArgumentException.class, () -> BridgeMain.joiningDevices(f.toString()), bad);
        }
    }
}
