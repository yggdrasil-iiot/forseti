package yggdrasil.forseti.cli.live;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.Main;
import yggdrasil.forseti.cli.recording.Recording;
import yggdrasil.forseti.cli.recording.ScenarioBuilder;
import yggdrasil.forseti.core.Json;

/** {@code recordings assemble}: the records of stage2, handed over as files, give the stage2 recording again; with other event ids they
 *  give the same judgement; and a file the binding does not admit is refused. */
class MesRecordsTest {
    static final Path ROOT = Path.of("..").toAbsolutePath().normalize();
    static final Path REGISTRY = ROOT.resolve("fixtures/registry"), PHYSICAL = ROOT.resolve("fixtures/physical/line2.json");
    static final String PYTHON = System.getProperty("forseti.python", "python");
    static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    @TempDir Path tmp;
    Path stage2;
    final List<ObjectNode> occupancy = new ArrayList<>(), incidents = new ArrayList<>();

    record Ran(int exit, String out, String err) {}

    static Ran forseti(String... args) {
        ByteArrayOutputStream o = new ByteArrayOutputStream(), e = new ByteArrayOutputStream();
        int exit = Main.run(args, new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true, StandardCharsets.UTF_8));
        return new Ran(exit, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8));
    }

    /** The occupancy events and incident revisions of stage2 in delivery order, as another system would hand them over. */
    @BeforeEach void stage2AsRecords() throws Exception {
        Path scenario = ROOT.resolve("fixtures/scenarios/stage2.json");
        ScenarioBuilder.build(scenario, REGISTRY, stage2 = tmp.resolve("stage2"));
        JsonNode s = Json.read(scenario);
        Map<String, Long> delivered = new HashMap<>();
        for (JsonNode i : s.path("incidents")) for (JsonNode r : i.path("revisions"))
            delivered.put(i.get("incidentId").asText() + r.get("revision").asText(), s.get("T0").longValue() + r.get("deliverAt").longValue());
        for (JsonNode v : values("mfg.occupancy")) occupancy.add(event("urn:forseti:schema:occupancy:1.0.0", v, v.get("eventTime").longValue(), v.get("eventTime").longValue()));
        for (JsonNode v : values("quality.incidents")) incidents.add(event("urn:forseti:schema:incident:1.0.0", v, v.get("revisionEventTime").longValue(),
            delivered.get(v.get("incidentId").asText() + v.get("revision").asText())));
        assertEquals(32, occupancy.size());
        assertEquals(5, incidents.size());
    }

    private List<JsonNode> values(String topic) throws Exception {
        List<JsonNode> l = new ArrayList<>();
        try (var files = Files.list(stage2.resolve(topic))) {
            for (Path p : files.sorted().toList()) for (String line : Files.readAllLines(p)) l.add(Json.read(line.getBytes(StandardCharsets.UTF_8)).get("value"));
        }
        return l;
    }

    private static ObjectNode event(String schema, JsonNode data, long time, long known) {
        ObjectNode e = Json.object();
        e.put("specversion", "1.0").put("id", UUID.nameUUIDFromBytes(data.toString().getBytes(StandardCharsets.UTF_8)).toString()).put("source", "urn:test:mes")
            .put("type", "test.recorded").put("time", STAMP.format(Instant.ofEpochMilli(time))).put("knownat", STAMP.format(Instant.ofEpochMilli(known)))
            .put("dataschema", schema).put("datacontenttype", "application/json");
        e.set("data", data);
        return e;
    }

    private Path written() throws Exception {
        Path dir = Files.createDirectories(tmp.resolve("records"));
        for (List<ObjectNode> l : List.of(occupancy, incidents)) l.sort(Comparator.comparing(e -> e.get("knownat").asText()));
        write(dir.resolve(MesRecords.OCCUPANCY), occupancy);
        write(dir.resolve(MesRecords.INCIDENTS), incidents);
        return dir;
    }

    private static void write(Path file, List<ObjectNode> events) throws Exception {
        StringBuilder sb = new StringBuilder();
        for (ObjectNode e : events) sb.append(Json.JSON.writeValueAsString(e)).append('\n');
        Files.writeString(file, sb);
    }

    private Ran assemble(Path physical, Path records) {
        return forseti("recordings", "assemble", "--physical", physical.toString(), "--records", records.toString(), "--registry", REGISTRY.toString(), "--out", tmp.resolve("out").toString());
    }

    @Test void theRecordsOfStage2GiveTheStage2RecordingAgain() throws Exception {
        Ran r = assemble(PHYSICAL, written());
        assertEquals(0, r.exit(), r.err());
        try (var files = Files.walk(stage2)) {
            for (Path p : files.filter(Files::isRegularFile).toList()) {
                String name = stage2.relativize(p).toString().replace('\\', '/');
                if (!name.equals(Recording.MANIFEST)) assertArrayEquals(Files.readAllBytes(p), Files.readAllBytes(tmp.resolve("out").resolve(name)), name);
            }
        }
        ObjectNode want = (ObjectNode) Json.read(stage2.resolve(Recording.MANIFEST)), have = (ObjectNode) Json.read(tmp.resolve("out").resolve(Recording.MANIFEST));
        assertEquals(ScenarioBuilder.ASSEMBLER, have.path("source").path("generator").asText());
        assertEquals(2, have.path("source").path("records").size());
        for (ObjectNode m : List.of(want, have)) { m.remove("source"); m.remove("name"); }
        assertEquals(want, have);
    }

    /** Ids that sort against the order of the events: an id must not decide anything. */
    @Test void otherEventIdsGiveTheSameJudgement() throws Exception {
        Map<String, String> renamed = new HashMap<>();
        for (ObjectNode e : occupancy) renamed.put(e.path("data").get("eventId").asText(), "mes-" + (900 - renamed.size()));
        for (ObjectNode e : occupancy) {
            ObjectNode d = (ObjectNode) e.get("data");
            for (String f : List.of("eventId", "arrivalEventId")) if (d.has(f)) d.put(f, renamed.get(d.get(f).asText()));
        }
        assertEquals(0, assemble(PHYSICAL, written()).exit());
        JsonNode[] reports = new JsonNode[2];
        List<List<String>> rows = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            Path work = tmp.resolve("compare" + i);
            Ran c = forseti("recordings", "compare", (i == 0 ? stage2 : tmp.resolve("out")).toString(), "--registry", REGISTRY.toString(), "--python", PYTHON, "--out", work.toString());
            assertEquals(0, c.exit(), c.out() + c.err());
            reports[i] = Json.read(work.resolve("compare-report.json"));
            rows.add(judged(work, i == 0 ? renamed : Map.of()));
        }
        assertEquals("equal", reports[1].path("outcome").asText());
        assertEquals("full", reports[1].path("groundTruth").path("scope").asText("full"));
        assertEquals(39, rows.get(0).size());
        assertEquals(rows.get(0), rows.get(1));
    }

    /** Every row of forseti.affected as car, incident, revision, status, reason and the arrivals it rests on. */
    private static List<String> judged(Path work, Map<String, String> renamed) throws Exception {
        List<String> l = new ArrayList<>();
        List<Path> journals;
        try (var files = Files.walk(work.resolve("core"))) { journals = files.filter(p -> p.toString().endsWith(".jsonl") && p.getParent().endsWith("forseti.affected")).sorted().toList(); }
        for (Path p : journals) for (String line : Files.readAllLines(p)) {
            JsonNode row = Json.read(line.getBytes(StandardCharsets.UTF_8)), body = row.path("value").path("body");
            if (body.isMissingNode()) continue;
            TreeSet<String> basis = new TreeSet<>();
            for (JsonNode b : body.path("basis")) { String id = b.path("visitRef").path("arrivalEventId").asText(); basis.add(renamed.getOrDefault(id, id) + "=" + b.path("bodyDigest").asText()); }
            l.add(row.path("key") + " " + row.path("value").path("envelope").path("revision") + " " + body.path("incident") + " " + body.path("status") + " " + body.path("reason") + " " + basis);
        }
        Collections.sort(l);
        return l;
    }

    @Test void aRecordOfAnotherCarLeavesTheTelemetryAlone() throws Exception {
        for (ObjectNode e : occupancy) {
            ObjectNode d = (ObjectNode) e.get("data");
            if (d.get("unitId").asText().equals("UNIT0000000000005")) d.put("unitId", "UNIT0000000000009");
        }
        Ran r = assemble(PHYSICAL, written());
        assertEquals(0, r.exit(), r.err());
        for (int p : List.of(1, 2, 4, 5)) assertArrayEquals(Files.readAllBytes(stage2.resolve("ot.messages/" + p + ".jsonl")), Files.readAllBytes(tmp.resolve("out/ot.messages/" + p + ".jsonl")));
        Set<String> units = new TreeSet<>();
        for (JsonNode v : Json.read(tmp.resolve("out").resolve(Recording.EXPECTED)).path("visits")) {
            units.add(v.get("unitId").asText());
            if (v.get("unitId").asText().equals("UNIT0000000000009")) assertEquals(0, v.path("toolsUsed").size(), "no physical visit of that car, so none of its tools");
        }
        assertTrue(units.contains("UNIT0000000000009") && !units.contains("UNIT0000000000005"), units.toString());
    }

    @Test void aFileTheBindingDoesNotAdmitIsRefusedWithItsLine() throws Exception {
        refused("occupancy.jsonl:1: occupancy refused by the binding profile (sources)", e -> data(e).put("source", "mes-line9"));
        refused("occupancy.jsonl:1: occupancy refused: schema-invalid", e -> data(e).put("deliverAt", 1));
        refused("occupancy.jsonl:1: occupancy refused by the binding profile (identity.pattern)", e -> data(e).put("unitId", "car 1"));
        refused("occupancy.jsonl:1: time differs from eventTime", e -> e.put("time", "2026-11-09T00:00:00.000Z"));
        refused("occupancy.jsonl:1: knownat is a UTC time with milliseconds", e -> e.put("knownat", "2026-11-09T00:10:00Z"));
        refused("occupancy.jsonl:1: knownat before time", e -> e.put("knownat", "2026-11-09T00:00:00.000Z"));
        refused("occupancy.jsonl:1: dataschema is not", e -> e.put("dataschema", "urn:forseti:schema:incident:1.0.0"));
        refused("occupancy at an undeclared station", e -> data(e).put("readPoint", "synthetic-site:line2:station9"));
        refused("occupancy.jsonl:2: the event id", e -> e.put("id", occupancy.get(1).get("id").asText()));
        Path records = written();
        Files.writeString(records.resolve("occupancy.jsonl"), Files.readString(records.resolve("occupancy.jsonl")).stripTrailing());
        assertTrue(assemble(PHYSICAL, records).err().contains("the last line is cut off"));
        List<String> lines = new ArrayList<>(Files.readAllLines(records.resolve("incidents.jsonl")));
        Collections.reverse(lines);
        Files.writeString(records.resolve("incidents.jsonl"), String.join("\n", lines) + "\n");
        write(records.resolve("occupancy.jsonl"), occupancy);
        assertTrue(assemble(PHYSICAL, records).err().contains("incidents.jsonl:2: knownat goes back"));
    }

    private static ObjectNode data(ObjectNode e) { return (ObjectNode) e.get("data"); }

    private void refused(String message, Consumer<ObjectNode> change) throws Exception {
        written();
        ObjectNode kept = occupancy.get(0), changed = kept.deepCopy();
        change.accept(changed);
        occupancy.set(0, changed);
        write(tmp.resolve("records").resolve(MesRecords.OCCUPANCY), occupancy);
        occupancy.set(0, kept);
        Ran r = assemble(PHYSICAL, tmp.resolve("records"));
        assertEquals(2, r.exit(), message);
        assertTrue(r.err().contains(message), message + " <> " + r.err());
        assertFalse(Files.exists(tmp.resolve("out")), message + ": nothing is written");
    }

    @Test void aPhysicalScenarioSaysNothingAboutTheRecords() throws Exception {
        Path records = written();
        assertTrue(assemble(ROOT.resolve("fixtures/scenarios/stage2.json"), records).err().contains("a physical scenario has no incidents"));
        ObjectNode s = (ObjectNode) Json.read(PHYSICAL);
        s.put("telemetryTo", 2400000);
        Path early = Files.write(tmp.resolve("early.json"), Json.pretty(s));
        assertTrue(assemble(early, records).err().contains("after telemetryTo 2400000"));
        ((ObjectNode) s.path("visits").get(0)).put("visitSeq", 1);
        assertTrue(assemble(Files.write(early, Json.pretty(s)), records).err().contains("no visitSeq"));
        assertEquals(2, forseti("recordings", "assemble", "--physical", PHYSICAL.toString(), "--records", records.toString(), "--registry", REGISTRY.toString(), "--out", records.toString()).exit());
        assertTrue(Files.exists(records.resolve("occupancy.jsonl")), "the records are still there");
    }
}
