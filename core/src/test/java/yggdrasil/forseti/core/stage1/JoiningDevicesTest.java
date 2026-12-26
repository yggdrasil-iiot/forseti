package yggdrasil.forseti.core.stage1;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.core.stage1.Fixtures.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.*;
import yggdrasil.forseti.core.rules.RuleSet;

/** Joining records of Q-wire event v2 at the door of stage 1; the twin of the oracle's test_joining, on the shared cases. */
class JoiningDevicesTest {
    static final JsonNode CASES = Json.read(Path.of("../docs/contracts/upstream/q-wire-event-v2-cases.json"));
    static final String DEVICE = S1 + ":joining1", TEXT = CASES.get("governed_definition").textValue(), SHA = sha(TEXT);
    /** Malformed on the wire in a way the ot.messages record no longer shows: the bridge refuses these (QWireJoiningTest). */
    static final Set<String> BRIDGE_ONLY = Set.of("stream-absent-from-one", "stream-differs", "stream-of-another-type", "number-absent-from-one", "number-differs",
        "number-of-another-type", "number-negative", "number-too-large", "historical-on-some", "replay-hash-absent-from-one", "replay-hash-absent-from-all",
        "replay-hash-differs", "replay-hash-of-another-definition", "record-kind-absent-from-one", "record-kind-differs", "unknown-kind-with-a-broken-number");
    static final RuleSet RULES = rules(DEVICE, SHA);

    static String sha(String text) { return Canonical.digestOf(text.getBytes(StandardCharsets.UTF_8)); }
    static RuleSet rules(String device, String sha) {
        ObjectNode pins = Fixtures.DEFINITIONS.deepCopy();
        pins.putObject(device).put("templateRef", "Test-JoiningResult").put("version", "1.0.0").put("sha256", sha);
        return Fixtures.line2(pins);
    }
    static JoiningDevices devices(String device, String text) { return JoiningDevices.of(Json.object().put(device, text), rules(device, sha(text))); }

    static JsonNode wire(String id) {
        for (JsonNode c : CASES.get("messages")) if (c.get("id").textValue().equals(id)) return c;
        throw new AssertionError(id);
    }
    /** The {@code ot.messages} record of a shared case, written from the field list of the design (Process messages). */
    static ObjectNode record(JsonNode c) {
        ObjectNode v = Json.object().put("edge", Driver.EDGE).put("device", DEVICE).put("birthPublishTs", Driver.BIRTH).put("bdSeq", 0).put("seq", 2)
            .put("publishTs", Driver.T).put("bridgeReceivedAt", Driver.T + 5).put("definitionSha256", SHA);
        JsonNode props = c.get("metrics").get(0).path("properties");
        Map.of("sample_stream", "sampleStream", "sample_seq", "sampleSeq", "record_kind", "recordKind")
            .forEach((w, f) -> { if (props.has(w)) v.set(f, props.get(w).get("value")); });
        if (v.has("recordKind")) v.put("group", "plant");
        ArrayNode ms = v.putArray("members");
        for (JsonNode m : c.get("metrics")) {
            ObjectNode x = ms.addObject().put("metric", m.get("name").textValue());
            x.set("value", m.path("is_null").asBoolean() ? NullNode.instance : m.get("value"));
            if (m.has("timestamp")) x.set("sourceTs", m.get("timestamp"));
            if (m.path("properties").has("missing_reason")) x.set("missingReason", m.get("properties").get("missing_reason").get("value"));
            x.set("type", m.get("type"));
        }
        return v;
    }
    static InputParser.Read read(String topic, JsonNode v) { return InputParser.read(new Inputs.Origin(topic, 0, 0), null, Canonical.bytes(v)); }
    static Routing.Rejected judged(Routing r, String topic, JsonNode v) {
        Routing.Rejected x = assertInstanceOf(Routing.Rejected.class, r.route(read(topic, v)));
        boolean stored = topic.equals(InputParser.MESSAGES) && Set.of("outside-sample-rules", "not-understood").contains(x.body().reason().wire());
        assertEquals(stored ? S1 : null, x.numberStation(), "its station gets a sound record, for the joining results");
        return x;
    }
    static Routing.Rejected judged(JsonNode v) { return judged(new Routing(RULES, devices(DEVICE, TEXT)), InputParser.MESSAGES, v); }

    static Stream<String> cases() {
        List<String> ids = new ArrayList<>();
        CASES.get("messages").forEach(c -> { if (!BRIDGE_ONLY.contains(c.get("id").textValue())) ids.add(c.get("id").textValue()); });
        return ids.stream();
    }

    @ParameterizedTest @MethodSource("cases")
    void everySharedCaseIsJudgedAsTheContractExpects(String id) {
        Routing.Rejected x = judged(record(wire(id)));
        String want = switch (wire(id).get("expect").textValue()) {
            case "accepted" -> "accepted:outside-sample-rules";
            case "malformed" -> "rejected:schema-invalid";
            default -> "rejected:not-understood";
        };
        assertEquals(want, x.body().reason().kind().wire() + ":" + x.body().reason().wire(), x.body().refs().toString());
        assertEquals(want.endsWith("schema-invalid"), x.body().refs().has("check"));
    }

    @ParameterizedTest @CsvSource(delimiter = '|', value = {
        "result-complete|{\"recordKind\":\"joining-result\"}", "idle|{\"recordKind\":\"intake-coverage\",\"entry\":\"idle\"}",
        "unknown-entry|{\"recordKind\":\"intake-coverage\",\"entry\":\"not-in-this-version\"}", "unknown-record-kind|{\"recordKind\":\"not-in-this-version\"}",
        "result-lacks-a-member|{\"check\":\"members\"}", "rejected-time-of-another-type|{\"check\":\"Intake/EventTime\"}"})
    void theLedgerSaysWhatTheRecordWasOrWhichCheckFailed(String id, String refs) {
        assertEquals(Json.read(refs.getBytes(StandardCharsets.UTF_8)), judged(record(wire(id))).body().refs());
    }

    @Test void anUnregisteredDeviceAndAnotherDefinitionAreRefused() {
        ObjectNode ok = record(wire("result-complete"));
        assertEquals("unknown-device", judged(new Routing(RULES), InputParser.MESSAGES, ok).body().reason().wire());
        assertEquals("definition-mismatch", judged(ok.deepCopy().put("definitionSha256", "0".repeat(64))).body().reason().wire());
        assertEquals("unknown-device", judged(ok.deepCopy().put("device", NR1)).body().reason().wire(), "a sample device never becomes one by its record_kind");
    }

    @Test void aJoiningRecordHasNoEventTimeAndItsSessionsMakeNoGap() {
        assertNull(Events.eventTime(read(InputParser.MESSAGES, record(wire("result-complete"))).record()));
        ObjectNode down = Json.object().put("edge", Driver.EDGE).put("device", DEVICE).put("birthPublishTs", Driver.BIRTH).put("bdSeq", 0).put("kind", "session-down").put("atSeq", 9);
        down.putObject("payload").put("from", Driver.T).putNull("to");
        assertEquals("outside-sample-rules", judged(new Routing(RULES, devices(DEVICE, TEXT)), InputParser.SESSIONS, down).body().reason().wire());
    }

    @ParameterizedTest @CsvSource({"Torque,\"120.5\"", "IsPartial,0", "ResultEvaluation,1.5", "ResultEvaluation,2147483648", "ResultId,7"})
    void aValueThatDoesNotFitItsTypeIsRefused(String metric, String bad) {
        ObjectNode v = record(wire("result-complete"));
        for (JsonNode m : v.get("members")) if (m.get("metric").textValue().equals(metric)) ((ObjectNode) m).set("value", Json.read(bad.getBytes(StandardCharsets.UTF_8)));
        assertEquals(Json.object().put("check", metric), judged(v).body().refs());
    }

    @Test void anUnusableDefinitionStopsTheRun() {
        assertSame(JoiningDevices.NONE, JoiningDevices.of(null, RULES));
        assertDoesNotThrow(() -> devices(DEVICE, TEXT));
        assertThrows(IllegalArgumentException.class, () -> JoiningDevices.of(Json.object().put(DEVICE, TEXT + " "), RULES), "another text");
        assertThrows(IllegalArgumentException.class, () -> JoiningDevices.of(Json.object().put("elsewhere", TEXT), RULES), "no pin");
        assertThrows(IllegalArgumentException.class, () -> JoiningDevices.of(Json.JSON.createArrayNode(), RULES));
        assertThrows(IllegalArgumentException.class, () -> devices(NR1, TEXT), "a sample device");
        assertThrows(IllegalArgumentException.class, () -> devices("synthetic-site:line2", TEXT), "under no station");
        for (String bad : List.of(TEXT.replace("\"VehicleId\",\"type\":\"String\"", "\"VehicleId\",\"type\":\"Int32\""), TEXT.replace("Torque", "Intake/Torque"), TEXT.replace("\"IsPartial\"", "\"Partial\""), "{}"))
            assertThrows(IllegalArgumentException.class, () -> devices(DEVICE, bad), bad);
    }
}
