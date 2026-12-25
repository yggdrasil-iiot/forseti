package yggdrasil.forseti.cli.harness;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.Main;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

/** {@code forseti run --lineage}: the OpenLineage events of one run on the committed smoke recording. scripts/check-lineage.py follows
 *  the links of a live run. */
class LineageTest {
    static final String KAFKA = "kafka://localhost:29092", TOOL = "bifrost://line2-plant recipe/tool-model";
    @TempDir Path tmp;

    record Ran(int exit, String out, String err) {}

    Ran run(long generation, Path out, String... more) throws IOException {
        Path state = tmp.resolve("state");
        if (!Files.exists(state)) ReferenceEngineTest.register(Files.createDirectories(state), 1, ReferenceEngineTest.REGISTRY, null);
        List<String> args = new ArrayList<>(List.of("run", "--engine", "core", "--recording", ReferenceEngineTest.SMOKE.toString(), "--registry",
            ReferenceEngineTest.REGISTRY.toString(), "--state", state.toString(), "--generation", Long.toString(generation), "--out", out.toString()));
        args.addAll(List.of(more));
        ByteArrayOutputStream o = new ByteArrayOutputStream(), e = new ByteArrayOutputStream();
        int exit = Main.run(args.toArray(String[]::new), new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true, StandardCharsets.UTF_8));
        return new Ran(exit, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8));
    }

    static List<JsonNode> events(Path f) throws IOException {
        List<JsonNode> l = new ArrayList<>();
        for (String s : Files.readAllLines(f)) l.add(Json.read(s.getBytes(StandardCharsets.UTF_8)));
        return l;
    }

    static Map<String, JsonNode> datasets(JsonNode event, String side) {
        Map<String, JsonNode> m = new TreeMap<>();
        for (JsonNode d : event.get(side)) m.put(d.get("namespace").asText() + " " + d.get("name").asText(), d);
        return m;
    }

    @Test void aRunReportsItsInputsPinsAndJournals() throws IOException {
        Path file = tmp.resolve("lineage.jsonl"), out = tmp.resolve("out");
        Ran r = run(1, out, "--lineage", file.toString(), "--lineage-kafka", KAFKA, "--lineage-topic-prefix", "p.");
        assertEquals(0, r.exit(), r.err());
        List<JsonNode> e = events(file);
        assertEquals(List.of("START", "COMPLETE"), e.stream().map(x -> x.get("eventType").asText()).toList());
        JsonNode record = Json.read(out.resolve("run.json")), start = e.get(0), end = e.get(1);
        for (JsonNode x : e) {
            assertEquals(record.get("runId"), x.at("/run/runId"));
            assertEquals("core-harness." + record.get("scope").asText(), x.at("/job/name").asText());
            JsonNode pins = x.at("/run/facets/forseti_pins");
            record.get("pins").fields().forEachRemaining(p -> assertEquals(p.getValue(), pins.get(p.getKey()), p.getKey()));
            assertEquals(record.at("/fixtureDigests/releaseSha256"), pins.at("/head/releaseSha256"));
        }
        assertEquals(record.at("/fixtureDigests/recordingManifestSha256"), end.at("/run/facets/forseti_pins/recordingManifestSha256"));
        assertTrue(start.get("outputs").isEmpty(), "nothing is written yet");

        Map<String, JsonNode> in = datasets(end, "inputs"), outs = datasets(end, "outputs");
        assertEquals(datasets(start, "inputs").keySet(), in.keySet());
        for (String t : List.of("ot.messages", "ot.sessions", "mfg.occupancy", "quality.incidents"))
            assertEquals(record.get("offsetRanges").get(t), in.get(KAFKA + " p." + t).at("/inputFacets/forseti_offsets/ranges"), t);
        // smoke's two nutrunners carry one template and version with different digests: both are inputs
        Set<String> tools = new TreeSet<>(), pinned = new TreeSet<>();
        for (JsonNode d : end.get("inputs")) if (TOOL.equals(d.get("namespace").asText() + " " + d.get("name").asText())) tools.add(d.at("/facets/version/datasetVersion").asText());
        for (JsonNode d : record.at("/pins/definitions")) if (d.get("templateRef").asText().equals("tool-model")) pinned.add(d.get("version").asText() + "@sha256:" + d.get("sha256").asText());
        assertEquals(2, pinned.size());
        assertEquals(pinned, tools);

        JsonNode work = outs.get("forseti://" + record.get("scope").asText() + " " + ReferenceEngineTest.WR);
        assertEquals(record.get("runId"), work.at("/facets/version/datasetVersion"));
        assertEquals(Canonical.digestOf(Files.readAllBytes(out.resolve("journals/" + ReferenceEngineTest.WR + "/0.jsonl"))), work.at("/outputFacets/forseti_journal/files").get("0.jsonl").asText());
        Set<String> written = new TreeSet<>();
        try (var s = Files.list(out.resolve("journals"))) { s.forEach(p -> written.add(p.getFileName().toString())); }
        if (Files.isDirectory(out.resolve("quarantine"))) written.add("forseti.quarantine");
        Set<String> named = new TreeSet<>();
        for (JsonNode d : end.get("outputs")) {
            JsonNode contract = d.at("/outputFacets/forseti_contract");
            named.add(d.get("name").asText());
            assertEquals(d.get("name"), contract.get("topic"));
            assertEquals("forseti-journals 1.1.0", contract.get("id").asText() + " " + contract.get("version").asText());
            assertEquals(Canonical.digestOf(Files.readAllBytes(Path.of("..", "schemas", JournalContract.FILE))), contract.get("sha256").asText());
        }
        assertEquals(written, named);
    }

    @Test void aRunThatBreaksReportsFail() throws IOException {
        Path file = tmp.resolve("lineage.jsonl"), out = Files.writeString(tmp.resolve("out"), "a file, not a directory");
        assertEquals(2, run(1, out, "--lineage", file.toString(), "--lineage-kafka", KAFKA).exit());
        List<JsonNode> e = events(file);
        assertEquals(List.of("START", "FAIL"), e.stream().map(x -> x.get("eventType").asText()).toList());
        assertEquals(e.get(0).at("/run/runId"), e.get(1).at("/run/runId"));
        assertTrue(e.get(1).at("/run/facets/errorMessage/message").asText().contains("FileAlreadyExistsException"));
        assertTrue(e.get(1).get("outputs").isEmpty());
        assertTrue(e.get(1).at("/run/facets/forseti_pins/recordingManifestSha256").isMissingNode(), "a COMPLETE-only field");
    }

    @Test void aRunWhoseStartCannotBeWrittenReportsNoFail() throws IOException {
        Path file = Files.createDirectory(tmp.resolve("lineage.jsonl")), out = tmp.resolve("out");
        assertEquals(2, run(1, out, "--lineage", file.toString(), "--lineage-kafka", KAFKA).exit());
        assertFalse(Files.exists(out.resolve("run.json")));
        try (var s = Files.list(file)) { assertEquals(0, s.count()); }
    }

    @Test void aRefusedRunReportsNothing() throws IOException {
        Path file = tmp.resolve("lineage.jsonl");
        assertEquals(1, run(7, tmp.resolve("out"), "--lineage", file.toString(), "--lineage-kafka", KAFKA).exit());
        assertFalse(Files.exists(file));
    }

    @Test void theFlagsGoTogether() throws IOException {
        Path out = tmp.resolve("out");
        String file = tmp.resolve("lineage.jsonl").toString();
        assertEquals(2, run(1, out, "--lineage", file).exit());
        assertEquals(2, run(1, out, "--lineage-kafka", KAFKA).exit());
        assertEquals(2, run(1, out, "--lineage", file, "--lineage-kafka", "localhost:29092").exit());
        assertEquals(2, run(1, out, "--lineage", file, "--lineage-kafka", KAFKA, "--replay", "event-time").exit());
        assertFalse(Files.exists(out));
    }
}
