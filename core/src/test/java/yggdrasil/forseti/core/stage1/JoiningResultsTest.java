package yggdrasil.forseti.core.stage1;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.core.stage1.Driver.*;
import static yggdrasil.forseti.core.stage1.Fixtures.*;
import static yggdrasil.forseti.core.stage1.JoiningDevicesTest.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.math.BigInteger;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.NegativeControls;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.*;
import yggdrasil.forseti.core.journal.Row;

/** What joining records show together (rule sheet S13); the twin of the oracle's test_joining, on the shared cases. */
class JoiningResultsTest {
    static final String U1 = "UNIT0000000000001", U2 = "UNIT0000000000002", STREAM = "3f0c2a52-6d0e-4c55-9d0b-0a6f5f1c7a01";
    static final Map<String, Object> RESULT = new LinkedHashMap<>(Map.of("ResultId", "R-1", "SequenceNumber", "41", "IsPartial", false, "IsSimulated", false, "ResultEvaluation", 1,
        "VehicleId", U1, "JointId", "J-07", "Torque", 120.5));
    static final long END = T + 20_000;
    private static final Map<String, String> TYPES = new HashMap<>();
    static { Json.read(TEXT.getBytes(java.nio.charset.StandardCharsets.UTF_8)).get("members").forEach(m -> TYPES.put(m.get("name").textValue(), m.get("type").textValue())); }

    /** A value of {@code over} that is null is a missing one. */
    static ObjectNode result(long seq, long t, Object... over) {
        Map<String, Object> of = new LinkedHashMap<>(RESULT);
        for (int i = 0; i < over.length; i += 2) of.put((String) over[i], over[i + 1]);
        ObjectNode v = JoiningDevicesTest.record(wire("result-complete")).put("sampleStream", STREAM);
        Json.putSafe(v, "sampleSeq", seq);
        ArrayNode ms = v.putArray("members");
        of.forEach((n, x) -> member(ms, n, x, TYPES.get(n), t));
        return v;
    }
    static ObjectNode intake(long seq, String entry, Object... over) {
        Map<String, Object> of = new LinkedHashMap<>();
        of.put("Entry", entry);
        if (entry.equals("opened")) of.put("ConfigSha256", "a".repeat(64));
        if (entry.equals("lost")) of.put("Reason", "queue-overflow");
        if (entry.equals("rejected")) { of.put("Reason", "undecodable"); of.put("EventTime", null); of.put("ResultId", null); of.put("SequenceNumber", null); }
        for (int i = 0; i < over.length; i += 2) of.put((String) over[i], over[i + 1]);
        ObjectNode v = result(seq, T).put("recordKind", "intake-coverage");
        ArrayNode ms = v.putArray("members");
        of.forEach((n, x) -> member(ms, "Intake/" + n, x, n.equals("EventTime") ? "Int64" : "String", T + 9999));
        return v;
    }
    private static void member(ArrayNode ms, String name, Object value, String type, long t) {
        ObjectNode m = Json.putSafe(ms.addObject().put("metric", name), "sourceTs", t).put("type", type);
        m.set("value", value == null ? NullNode.instance : Json.JSON.valueToTree(value));
        if (value == null) m.put("missingReason", "not-provided");
    }

    static Driver driver() {
        Driver d = new Driver(RULES, S1, NegativeControls.NONE, devices(DEVICE, TEXT));
        d.roundTrip = true;
        return d;
    }
    static Driver shown(List<ObjectNode> values) {
        Driver d = driver();
        d.input(InputParser.OCCUPANCY, arrival("A", T, U1, S1));
        d.input(InputParser.OCCUPANCY, departure("Ad", END, U1, S1, "A"));
        values.forEach(v -> d.input(InputParser.MESSAGES, v));
        d.cut(T);
        return d;
    }
    static Driver shown(ObjectNode... values) { return shown(List.of(values)); }
    /** The current rows, by {@code kind:resultId}, {@code kind:sampleSeq} or {@code coverage:}. */
    static Map<String, JsonNode> table(Driver d) {
        Map<String, JsonNode> t = new TreeMap<>();
        for (Object o : d.outputs) if (o instanceof Row r && r.topic().equals(Stage1.JOINING_RESULTS)) {
            JsonNode k = r.logicalKey();
            t.put(k.get("kind").textValue() + ":" + (k.has("resultId") ? k.get("resultId").asText() : k.path("sampleSeq").asText("")), r.body());
        }
        return t;
    }
    static String verdict(JsonNode b) { return b.get("conclusion").asText() + " " + b.get("state").asText() + " " + b.get("reason").asText() + " " + b.get("attributedTo").path("arrivalEventId").asText("-"); }
    static long revisions(Driver d) { return d.outputs.stream().filter(o -> o instanceof Row r && r.topic().equals(Stage1.JOINING_RESULTS)).count(); }

    static Stream<String> results() { return ids("results"); }
    static Stream<String> sets() { return ids("sets"); }
    private static Stream<String> ids(String group) { List<String> l = new ArrayList<>(); CASES.get(group).forEach(c -> l.add(c.get("id").textValue())); return l.stream(); }
    private static JsonNode shared(String group, String id) { for (JsonNode c : CASES.get(group)) if (c.get("id").textValue().equals(id)) return c; throw new AssertionError(id); }

    @ParameterizedTest @MethodSource("results")
    void everySharedResultSetHasTheContractsConclusion(String id) {
        JsonNode c = shared("results", id);
        List<JoiningResults.Joined> records = new ArrayList<>();
        for (JsonNode r : c.get("records")) {
            ObjectNode v = result(records.size(), r.get("time").longValue()).put("device", r.get("device").textValue());
            ArrayNode ms = v.putArray("members");
            r.get("metrics").fields().forEachRemaining(e -> {
                boolean missing = e.getValue().isObject() || e.getValue().isNull();
                member(ms, e.getKey(), missing ? null : e.getValue(), TYPES.get(e.getKey()), r.get("time").longValue());
                if (missing && e.getValue().has("missing_reason")) ((ObjectNode) ms.get(ms.size() - 1)).set("missingReason", e.getValue().get("missing_reason"));
            });
            records.add(JoiningResults.of(JoiningDevicesTest.read(InputParser.MESSAGES, v).record()));
        }
        List<JoiningResults.Out> out = JoiningResults.rows(records, List.of());
        Collections.reverse(records);
        assertEquals(text(out), text(JoiningResults.rows(records, List.of())), "the order of arrival changes nothing");
        int found = 0;
        for (JsonNode e : c.get("expect")) for (JoiningResults.Out x : out)
            if (x.key().path("resultId").equals(e.get("ResultId")) && x.key().get("device").equals(e.get("device"))) {
                found++;
                assertEquals(e.get("conclusion"), x.body().get("conclusion"));
                TreeSet<Integer> used = new TreeSet<>(), want = new TreeSet<>();
                x.body().get("contents").forEach(k -> { if (k.get("used").booleanValue()) k.get("records").forEach(r -> used.add(r.get("sampleSeq").intValue())); });
                e.get("used").forEach(u -> want.add(u.intValue()));
                assertEquals(want, used);
            }
        assertEquals(c.get("expect").size(), found);
        assertEquals(found, out.stream().filter(x -> x.key().get("kind").asText().equals("result")).count());
    }
    private static TreeSet<String> text(List<JoiningResults.Out> l) { TreeSet<String> s = new TreeSet<>(); l.forEach(x -> s.add(Canonical.utf8(Canonical.bytes(x.key())) + Canonical.utf8(Canonical.bytes(x.body())))); return s; }

    @ParameterizedTest @MethodSource("sets")
    void everySharedSetShowsTheNumbersTheContractNames(String id) {
        JsonNode c = shared("sets", id);
        Driver d = driver();
        c.get("messages").forEach(m -> d.input(InputParser.MESSAGES, record(m)));
        d.cut(T);
        assertEquals(c.get("refused").intValue(), d.rejections.stream().filter(x -> x.body().reason().wire().equals("schema-invalid")).count());
        Map<String, String> fields = Map.of("missing", "missing", "conflicts", "conflict", "notUnderstood", "not_understood");
        fields.forEach((mine, theirs) -> {
            ArrayNode named = Json.JSON.createArrayNode();
            for (JsonNode s : table(d).get("coverage:").get("streams")) for (JsonNode r : s.get(mine))
                for (int q = r.get("from").intValue(); q <= r.get("to").intValue(); q++) named.addObject().put("stream", s.get("sampleStream").textValue()).put("seq", q);
            assertEquals(c.get(theirs).toString(), named.toString(), mine);
        });
    }

    @Test void theVehicleNumberDecidesTheVisitAndTheTimeOnlyConfirmsIt() {
        assertEquals("one-result attributed null A", verdict(table(shown(result(0, T + 5000))).get("result:R-1")));
        assertEquals("one-result unattributed no-vehicle -", verdict(table(shown(result(0, T + 5000, "VehicleId", null))).get("result:R-1")));
        assertEquals("one-result unattributed no-vehicle -", verdict(table(shown(result(0, T + 5000, "VehicleId", ""))).get("result:R-1")));
        assertEquals("one-result unattributed vehicle-mismatch -", verdict(table(shown(result(0, T + 5000, "VehicleId", U2))).get("result:R-1")));
        assertEquals("one-result unattributed no-visit -", verdict(table(shown(result(0, T - 50_000, "VehicleId", "UNKNOWN"))).get("result:R-1")));
        assertEquals("one-result unattributed outside-visit -", verdict(table(shown(result(0, END + 150_000))).get("result:R-1")));
        assertEquals("one-result unattributed simulated -", verdict(table(shown(result(0, T + 5000, "IsSimulated", true))).get("result:R-1")));
        assertEquals("one-result unattributed ambiguous -", verdict(table(shown(result(0, T + 5000), result(1, END + 150_000))).get("result:R-1")));
    }

    @Test void aLaterVisitTakesAnEarlierResultAndItsRetractionReleasesIt() {
        Driver d = driver();
        d.input(InputParser.MESSAGES, result(0, T + 5000));
        d.cut(T);
        assertEquals("one-result unattributed no-visit -", verdict(table(d).get("result:R-1")));
        d.input(InputParser.OCCUPANCY, arrival("A", T, U1, S1));
        d.cut(T);
        assertEquals("one-result attributed null A", verdict(table(d).get("result:R-1")));
        d.input(InputParser.OCCUPANCY, declared(arrival("A", T, U1, S1), DID_NOT_OCCUR, T + 6000));
        d.cut(T);
        assertEquals("one-result unattributed visit-retracted -", verdict(table(d).get("result:R-1")));
        long before = revisions(d);
        d.input(InputParser.MESSAGES, result(0, T + 5000));   // redelivered
        d.cut(T);
        d.cut(T);
        assertEquals(before, revisions(d), "an unchanged row is not written again");
        // the cuts brought no time: a row that a timer at W1 caused would belong to the cut before
        for (Object o : d.outputs) if (o instanceof Row r && r.topic().equals(Stage1.JOINING_RESULTS)) {
            assertEquals("input", r.envelope().cause().get("kind").asText());
            assertNotNull(r.envelope().trigger());
        }
    }

    @Test void aNumberWithTwoContentsIsEvidenceForNeither() {
        List<ObjectNode> l = List.of(result(0, T + 5000), result(0, T + 5000, "ResultId", "R-2"), intake(0, "lost"));
        Map<String, JsonNode> t = table(shown(l));
        for (String k : List.of("result:R-1", "result:R-2", "intake:0")) assertEquals("withdrawn", t.get(k).get("conclusion").asText(), k);
        assertEquals("[{\"from\":0,\"to\":0}]", t.get("coverage:").get("streams").get(0).get("conflicts").toString());
        Driver d = shown(l.get(0));
        d.input(InputParser.MESSAGES, l.get(1));
        d.cut(T);
        assertEquals("withdrawn unattributed undecided -", verdict(table(d).get("result:R-1")), "a conflict found later takes the row back");
    }

    @Test void aRejectedResultMarksEveryVisitItMayBelongToAndALossMarksNone() {
        Map<String, JsonNode> t = table(shown(intake(0, "opened"), intake(1, "rejected", "EventTime", T + 5000, "ResultId", "R-9", "SequenceNumber", "7"), intake(2, "rejected"),
            intake(3, "lost"), intake(4, "idle"), intake(5, "rejected", "EventTime", -1), result(6, T + 5000, "ResultId", "NA")));
        assertEquals(List.of("coverage:", "intake:0", "intake:1", "intake:2", "intake:3", "intake:5", "intake:6"), List.copyOf(t.keySet()));
        List<Integer> marks = new ArrayList<>();
        for (int i : new int[] {0, 1, 2, 3, 5, 6}) marks.add(t.get("intake:" + i).get("visits").size());
        assertEquals(List.of(0, 1, 0, 0, 0, 1), marks);
        assertTrue(t.get("intake:5").get("eventTime").isNull());
        assertEquals("result-without-id", t.get("intake:6").get("entry").asText());
        assertEquals("R-9 7", t.get("intake:1").get("resultId").asText() + " " + t.get("intake:1").get("sequenceNumber").asText());
    }

    /** {@code numbers}: event-time offset, SequenceNumber, in turn. */
    static String gaps(List<ObjectNode> more, Object... numbers) {
        List<ObjectNode> l = new ArrayList<>(more);
        for (int i = 0; i < numbers.length; i += 2) l.add(result(i, T + (Integer) numbers[i], "ResultId", "R-" + i, "SequenceNumber", numbers[i + 1]));
        StringBuilder b = new StringBuilder();
        table(shown(l)).get("coverage:").get("sequenceGaps").forEach(g -> b.append(g.get("from").asText()).append('-').append(g.get("to").asText()).append(' '));
        return b.toString().trim();
    }
    @Test void aHoleInTheSequenceNumbersIsAHintAndLateOrRestartedNumbersMakeNone() {
        assertEquals("43-45", gaps(List.of(), 1, "41", 2, "42", 3, "46"));
        assertEquals("", gaps(List.of(), 1, "41", 3, "43", 2, "42"));
        assertEquals("", gaps(List.of(intake(9, "rejected", "SequenceNumber", "42")), 1, "41", 2, "43"));
        assertEquals("42-42 44-44", gaps(List.of(intake(9, "rejected", "SequenceNumber", "43")), 1, "41", 2, "45"));
        assertEquals("", gaps(List.of(), 1, "18446744073709551615", 2, "0", 3, "1"));
        assertEquals("9007199254740994-9007199254740994", gaps(List.of(), 1, "9007199254740993", 2, "9007199254740995"));
        assertEquals("", gaps(List.of(), 1, "1", 2, "x", 3, "007", 4, "2"));
        assertEquals("2-4 6-9", gaps(List.of(), 1, "1", 2, "10", 3, "5", 4, "1", 5, "5"));
    }

    @Test void theStoredStateKeepsEveryValueAsItWas() {
        Driver d = shown(result(0, T + 5000, "Torque", 120), result(1, T + 5000, "Torque", 1e300, "ResultId", "R-2", "SequenceNumber", BigInteger.TWO.pow(63).toString()));
        assertArrayEquals(Canonical.bytes(d.state.toJson()), Canonical.bytes(Stage1State.fromJson(Json.read(Canonical.bytes(d.state.toJson()))).toJson()));
        List<Double> torque = new ArrayList<>();
        d.state.joined.values().forEach(x -> torque.add(((DoubleNode) x.get("Torque")).doubleValue()));
        assertEquals(Set.of(120.0, 1e300), Set.copyOf(torque));
        assertTrue(Stage1SegmentsTest.kinds(d.state).contains(Stage1State.JOINED));
    }

    @Test void anExpiredOpenVisitTakesNoResultOnceTheNextVehicleIsThere() {
        Driver d = driver();
        d.input(InputParser.OCCUPANCY, arrival("A", T, U1, S1));
        long next = T + 30L * 24 * 3600 * 1000;
        d.cut(next - 1);
        assertEquals(1, d.state.expired.size());
        d.input(InputParser.OCCUPANCY, arrival("B", next, "UNIT0000000000002", S1));
        d.input(InputParser.MESSAGES, result(0, next + 60_000));
        d.cut(next);
        assertEquals("one-result unattributed vehicle-mismatch -", verdict(table(d).get("result:R-1")));
    }

    @Test void anExpiredVisitStillTakesAResultWithinTheHorizon() {
        Driver d = shown();
        d.cut(END + H + L);
        assertEquals(1, d.state.expired.size());
        d.input(InputParser.MESSAGES, result(0, T + 5000));
        d.cut(d.w1);
        assertEquals("one-result attributed null A", verdict(table(d).get("result:R-1")));
    }

    static final long H = 86_400_000, L = 720_000;
    /** When a record of {@code t} can no longer meet a visit that changes: {@code tolE + H + L} later. */
    static long done(long t) { return t + 45_000 + H + L; }
    private static String ranges(Driver d, String field) {
        StringBuilder b = new StringBuilder();
        table(d).get("coverage:").get("streams").get(0).get(field).forEach(g -> b.append(g.get("from").asText()).append('-').append(g.get("to").asText()).append(' '));
        return b.toString().trim();
    }

    @Test void aRecordIsKeptUntilItsHorizonAndItsRowsStayAfterIt() {
        Driver d = shown(result(0, T + 5000), result(2, T + 6000, "ResultId", "R-2"));
        Map<String, JsonNode> before = table(d);
        d.cut(done(T + 6000) - 1);
        assertEquals(1, d.state.joined.size(), "the first is done, the second a millisecond short");
        d.cut(done(T + 6000));
        assertTrue(d.state.joined.isEmpty());
        assertEquals(before, table(d));
        assertEquals("1-1", ranges(d, "missing"), "a number that was dropped is not missing");
        assertTrue(Stage1SegmentsTest.kinds(d.state).contains(Stage1State.JOINED_NUMBERS));
    }

    @Test void aRecordOfAVisitStillOnlineIsKept() {
        Driver d = driver();
        d.input(InputParser.OCCUPANCY, arrival("A", T, U1, S1));
        d.input(InputParser.OCCUPANCY, departure("Ad", T + H, U1, S1, "A"));
        d.input(InputParser.MESSAGES, result(0, T + 5000));
        d.cut(T + H + H + L - 1);
        assertEquals(1, d.state.joined.size());
        d.cut(T + H + H + L);
        assertTrue(d.state.joined.isEmpty());
        assertEquals("one-result attributed null A", verdict(table(d).get("result:R-1")));
    }

    @Test void theRecordsOfOneResultLeaveTogether() {
        Driver d = shown(result(0, T + 5000, "IsPartial", true, "Torque", 10.0), result(1, T + 5000 + H));
        d.cut(done(T + 5000));
        assertEquals(2, d.state.joined.size(), "the final one can still be corrected, so the row keeps both");
        d.cut(done(T + 5000 + H));
        assertTrue(d.state.joined.isEmpty());
        assertEquals("final-used", table(d).get("result:R-1").get("conclusion").asText());
    }

    @Test void aLateRecordChangesNoRowAndIsReported() {
        Driver d = shown(result(0, T + 5000), result(3, T + 5000, "ResultId", "R-3"));
        d.cut(done(T + 10_000));
        JsonNode kept = table(d).get("result:R-1");
        d.input(InputParser.MESSAGES, result(1, d.w1, "Torque", 130.0));                          // the result again with another content, on time
        d.input(InputParser.MESSAGES, result(0, d.w1, "ResultId", "R-9"));                        // its number again
        d.input(InputParser.MESSAGES, result(2, T + 5000, "ResultId", "R-2"));                    // a new result, too late
        d.input(InputParser.MESSAGES, intake(4, "idle"));
        d.input(InputParser.MESSAGES, result(5, d.w1, "ResultId", "R-5"));                        // a new result, on time
        d.cut(d.w1);
        Map<String, JsonNode> t = table(d);
        assertEquals(kept, t.get("result:R-1"));
        assertFalse(t.containsKey("result:R-2") || t.containsKey("result:R-9") || t.containsKey("intake:4"));
        assertTrue(t.containsKey("result:R-5"));
        for (String k : List.of("intake:0", "intake:1", "intake:2")) assertEquals("late result", t.get(k).get("conclusion").asText() + " " + t.get(k).get("entry").asText(), k);
        assertEquals("R-2 " + (T + 5000) + " 0", t.get("intake:2").get("resultId").asText() + " " + t.get("intake:2").get("eventTime").asLong() + " " + t.get("intake:2").get("visits").size());
        assertEquals("0-2 4-4", ranges(d, "late"));
        assertEquals("", ranges(d, "missing"));
        assertEquals(1, d.state.joined.size());
        long n = revisions(d);
        d.input(InputParser.MESSAGES, result(2, T + 5000, "ResultId", "R-2"));
        d.cut(d.w1);
        assertEquals(n, revisions(d), "a late record that comes again is reported once");
    }

    @Test void theNumberOfAResultThatLeftIsNoHole() {
        Driver d = shown(result(0, T, "IsPartial", true, "SequenceNumber", "10"), result(1, T + 2000, "ResultId", "R-2", "SequenceNumber", "11"), result(2, T + 5000, "SequenceNumber", "13"));
        d.cut(done(T + 2000));
        assertEquals(2, d.state.joined.size(), "the first one waits for its final one");
        assertEquals("[{\"from\":\"12\",\"to\":\"12\"}]", table(d).get("coverage:").get("sequenceGaps").toString());
        d.input(InputParser.MESSAGES, result(3, T, "ResultId", "R-3", "SequenceNumber", "12"));
        d.cut(d.w1);
        assertEquals("[]", table(d).get("coverage:").get("sequenceGaps").toString(), "a late one was seen too");
    }

    @Test void aRejectedResultWaitsForTheVisitsOfItsEventTime() {
        long at = T + 3_600_000;   // the tool's clock; the record's own time is Muninn's, T + 9999
        for (long event : new long[] {at, at + 305_000, at + 305_001}) {   // inside, on the end of the window, past it
            Driver d = driver();
            ObjectNode a = arrival("A", at, U1, S1);
            d.input(InputParser.OCCUPANCY, a);
            d.input(InputParser.OCCUPANCY, departure("Ad", at + 260_000, U1, S1, "A"));
            d.input(InputParser.MESSAGES, intake(0, "rejected", "EventTime", event));
            d.cut(done(T + 9999));
            assertEquals(1, d.state.joined.size());
            assertEquals(event > at + 305_000 ? 0 : 1, table(d).get("intake:0").get("visits").size());
            d.input(InputParser.OCCUPANCY, declared(a, DID_NOT_OCCUR, at + 6000));
            d.cut(d.w1);
            assertEquals(0, table(d).get("intake:0").get("visits").size(), "the visit was cancelled in time");
            d.cut(done(event) - 1);
            assertEquals(1, d.state.joined.size());
            d.cut(Math.max(done(event), at + 260_000 + H + L));   // a cancelled visit is online until it expires
            assertTrue(d.state.joined.isEmpty());
        }
    }

    @Test void aCopyOfAKeptRecordIsNoLateRecordAndAReusedResultIdIsOne() {
        Driver d = driver();
        d.input(InputParser.OCCUPANCY, arrival("A", T, U1, S1));
        d.input(InputParser.OCCUPANCY, departure("Ad", T + H, U1, S1, "A"));
        d.input(InputParser.MESSAGES, result(0, T + 5000));
        d.cut(done(T + 5000));
        Map<String, JsonNode> before = table(d);
        d.input(InputParser.MESSAGES, result(0, T + 5000));
        d.cut(d.w1);
        assertEquals(before, table(d));
        d.cut(T + 2 * H + L);
        d.input(InputParser.MESSAGES, result(7, d.w1, "VehicleId", U2));
        d.cut(d.w1);
        assertEquals(before.get("result:R-1"), table(d).get("result:R-1"));
        assertEquals("late", table(d).get("intake:7").get("conclusion").asText());
    }

    @Test void aLateReportGivesWayToARecordOfItsNumberThatIsInTime() {
        Driver d = driver();
        d.cut(done(T + 5000) - 1);
        d.input(InputParser.MESSAGES, result(8, T + 5000));
        d.input(InputParser.MESSAGES, result(9, T + 4999, "ResultId", "R-2"));
        d.cut(done(T + 5000));
        assertEquals("late", table(d).get("intake:9").get("conclusion").asText(), "a millisecond too late");
        assertTrue(table(d).containsKey("result:R-1"));
        d.input(InputParser.MESSAGES, result(9, d.w1, "ResultId", "NA"));
        d.cut(d.w1);
        assertEquals("reported", table(d).get("intake:9").get("conclusion").asText());
        assertEquals("9-9", ranges(d, "late"));
    }

    @Test void aRecordNotUnderstoodHasNoEventTimeAndARejectedOneIsLateByTheLaterTime() {
        Driver d = driver();
        d.cut(done(T + 9999));
        d.input(InputParser.MESSAGES, intake(0, "not-in-this-version", "EventTime", T + H));
        d.input(InputParser.MESSAGES, intake(1, "rejected", "EventTime", T + 9999));
        d.input(InputParser.MESSAGES, intake(2, "rejected", "EventTime", T + 10_000));
        d.cut(d.w1);
        assertEquals("0-1", ranges(d, "late"));
        assertEquals("", ranges(d, "notUnderstood"));
        assertEquals("reported", table(d).get("intake:2").get("conclusion").asText());
    }

    @Test void aSetOfNumbersHoldsRanges() {
        JoiningResults.NumberSet s = new JoiningResults.NumberSet();
        for (long n : new long[] {5, 3, 4, 9, 0, 9}) s.add(n);
        assertEquals("[{\"from\":0,\"to\":0},{\"from\":3,\"to\":5},{\"from\":9,\"to\":9}]", s.toJson().toString());
        assertEquals("[{\"from\":1,\"to\":2},{\"from\":6,\"to\":8}]", s.missing().toJson().toString());
        s.remove(4); s.remove(7);
        assertTrue(s.contains(3) && !s.contains(4) && s.contains(5) && s.highest() == 9);
        assertEquals(s.toJson(), JoiningResults.NumberSet.fromJson(s.toJson()).toJson());
        assertEquals("[{\"from\":3,\"to\":3}]", new JoiningResults.NumberSet().add(BigInteger.valueOf(1), BigInteger.valueOf(4)).minus(new JoiningResults.NumberSet().add(1).add(2).add(4).add(5)).toJson().toString());
        BigInteger top = BigInteger.TWO.pow(64).subtract(BigInteger.ONE);
        assertEquals("[{\"from\":\"" + top + "\",\"to\":\"" + top + "\"}]", JoiningResults.NumberSet.fromJson(new JoiningResults.NumberSet().add(top).toText()).toText().toString());
        s.add(BigInteger.ONE, BigInteger.valueOf(8));
        assertEquals("[{\"from\":0,\"to\":9}]", s.toJson().toString());
    }
}
