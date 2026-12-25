package yggdrasil.forseti.cli.gate;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.gate.RunFold.Disp;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.release.*;
import yggdrasil.forseti.core.rules.RuleSet;

/** Two states of a run the gate's readers must report on and not stop at: an input nobody could read, whose disposition has the identity
 *  null (the journal contract: "Null when the input could not be read"), and a sample accepted before its station had a watermark. */
class UnreadableInputTest {
    static final Path ROOT = RecordingCompareTest.ROOT, SMOKE = ROOT.resolve("fixtures/recordings/smoke"), REGISTRY = ROOT.resolve("fixtures/registry");

    @TempDir Path tmp;

    /** A disposition row of {@code ot.messages/1/<offset>}; {@code identity} null leaves the field out. */
    static String row(long offset, JsonNode identity) {
        ObjectNode line = Json.object();
        line.set("key", Json.object().put("generation", 1).put("inputOffset", offset).put("inputPartition", 1).put("inputTopic", "ot.messages").put("part", "message"));
        ObjectNode v = line.putObject("value"), b = v.putObject("body").put("disposition", "rejected").put("reason", "schema-invalid");
        if (identity != null) b.set("identity", identity);
        v.put("revision", 1);
        return Canonical.utf8(Canonical.bytes(line));
    }

    @Test void aDispositionWithTheIdentityNullFoldsAndGroupsAsTheOracleWritesIt() throws Exception {
        Journals j = new Journals(tmp).line(RunFold.LEDGER1, 0, row(0, Json.JSON.nullNode())).line(RunFold.LEDGER1, 0, row(1, Json.JSON.nullNode()))
            .progress(RunFold.LEDGER1, 0, 1, 1000, 1);
        try (RunFold f = j.fold(1)) {
            assertTrue(f.findings.clean(), f.findings.describe());
            Set<String> groups = new TreeSet<>();
            for (Disp d : f.dispositions()) groups.add(Comparison.groupKey(d.topic(), d.identity(), d.part()));
            assertEquals(Set.of("{\"identity\":{\"offset\":0,\"partition\":1,\"topic\":\"ot.messages\"},\"inputKind\":\"ot.messages\",\"part\":\"message\"}",
                "{\"identity\":{\"offset\":1,\"partition\":1,\"topic\":\"ot.messages\"},\"inputKind\":\"ot.messages\",\"part\":\"message\"}"), groups);
        }
    }

    @Test void aDispositionWithoutTheIdentityFieldIsStillRefused() throws Exception {
        Journals j = new Journals(tmp).line(RunFold.LEDGER1, 0, row(0, null)).progress(RunFold.LEDGER1, 0, 1, 1000, 1);
        assertThrows(IllegalArgumentException.class, () -> j.fold(1));
    }

    @Test void unreadableInputsInARecordingEqualTheOracleAtEveryCut() throws Exception {
        Path rec = tmp.resolve("unreadable");
        copy(ROOT.resolve("fixtures/recordings/smoke-incident"), rec);
        String key = "synthetic-site:line2:station1:nutrunner1";
        insert(rec, "ot.messages", 1, 100, List.of(line(key, "{\"edge\":\"edge-line2\"}"), line(key, "{\"edge\":\"edge-line2\"}"), line(key, "{\"edge\":7}")));
        insert(rec, "ot.sessions", 1, 0, List.of(line(key, "{\"kind\":\"no-such-kind\"}")));
        insert(rec, "mfg.occupancy", 0, 0, List.of(line("x", "{\"eventId\":\"occ-x\"}")));
        insert(rec, "quality.incidents", 1, 0, List.of(line("x", "{\"incidentId\":\"inc-x\"}"), line("x", "{\"incidentId\":\"inc-x\"}")));
        Path out = tmp.resolve("out");
        RecordingCompareTest.Ran r = compare(rec, out);
        assertEquals(0, r.exit(), r.out() + r.err());
        JsonNode rep = Json.read(out.resolve(RecordingCompare.REPORT));
        assertEquals(0, rep.path("differences").asLong(), r.out());
        assertEquals(rep.path("cuts").asLong(), rep.path("cutsCompared").asLong());
        assertEquals(0, rep.path("findings").size(), r.out());
        assertEquals(0, rep.path("dispositionCoverage").path("inputsWithoutDisposition").asLong());
        long unread = 0;
        for (String ledger : RunFold.LEDGERS) try (Stream<Path> s = Files.list(out.resolve("core/journals").resolve(ledger))) {
            for (Path f : s.toList()) for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) if (Json.read(l.getBytes(StandardCharsets.UTF_8)).path("value").path("body").path("identity").isNull()) unread++;
        }
        assertEquals(7, unread, "every added input is in a ledger, with the identity null");
    }

    @Test void aSampleAcceptedBeforeItsStationHadAWatermarkHasNoLateness() throws Exception {
        Path out = tmp.resolve("out");
        RecordingCompareTest.Ran r = compare(SMOKE, out);
        assertEquals(0, r.exit(), r.out() + r.err());
        ObjectNode cuts = (ObjectNode) Json.read(out.resolve("core/cuts.json"));
        JsonNode run = Json.read(out.resolve("core/run.json"));
        Integrity.Measures plain = measures(out, cuts, run);
        assertNotNull(plain.longestAt());
        // the smoke recording under min over partitions: W1 never leaves its start value, so every admissionW is that value
        int set = 0;
        for (JsonNode c : cuts.get("cuts")) for (JsonNode s : c.get("perStation")) { ((ObjectNode) s).put("admissionW", -Json.MAX_SAFE); set++; }
        assertTrue(set > 0);
        Integrity.Measures m = measures(out, cuts, run);
        assertEquals(new Integrity.Measures(0, null, 0, plain.inputsWithoutDisposition(), plain.deliveries()), m);
    }

    private static Integrity.Measures measures(Path out, JsonNode cuts, JsonNode run) throws Exception {
        JsonNode manifest = Json.read(SMOKE.resolve("manifest.json")), rule = manifest.get("rule");
        Path mappings = REGISTRY.resolve("mappings");
        long now = GateSigner.now(mappings, Json.text(rule, "stream"));
        RuleSet rules = RuleSet.load(ReleaseReader.read(mappings, HeadVerifier.verify(mappings, Json.text(rule, "stream"), TrustedKeys.load(ROOT.resolve("fixtures/trusted-keys.jsonl")),
            new FloorStore(out.resolve("test-floors")), now)), Json.text(rule, "attributionRuleId"), Json.text(rule, "attributionRuleVersion"), manifest.get("definitions"));
        Map<String, List<Integer>> subscribed = new TreeMap<>();
        run.path("subscribed").fields().forEachRemaining(e -> { List<Integer> l = new ArrayList<>(); e.getValue().forEach(x -> l.add(x.asInt())); subscribed.put(e.getKey(), l); });
        try (RunFold f = new RunFold(out.resolve("core"), null, run.path("generation").asLong(1), true)) {
            for (JsonNode c : cuts.get("cuts")) f.advance(c.get("cutId").asLong());
            f.finish();
            return Integrity.check(f, SMOKE, cuts, subscribed, rules, manifest.get("definitions"), Map.of());
        }
    }

    private static RecordingCompareTest.Ran compare(Path rec, Path out) {
        return RecordingCompareTest.forseti("recordings", "compare", rec.toString(), "--registry", REGISTRY.toString(), "--python", RecordingCompareTest.PYTHON, "--out", out.toString());
    }

    private static String line(String key, String value) { return "{\"offset\":0,\"timestamp\":null,\"key\":\"" + key + "\",\"headers\":{},\"value\":" + value + "}"; }

    private static void copy(Path from, Path to) throws Exception {
        try (Stream<Path> s = Files.walk(from)) {
            for (Path f : s.toList()) { Path t = to.resolve(from.relativize(f).toString()); if (Files.isDirectory(f)) Files.createDirectories(t); else Files.copy(f, t); }
        }
    }

    /** Puts lines after {@code at} of one partition, renumbers it, and moves the batches and the digest of the manifest with it. */
    private static void insert(Path rec, String topic, int p, int at, List<String> added) throws Exception {
        Path f = rec.resolve(topic).resolve(p + ".jsonl");
        List<String> l = new ArrayList<>(Files.readAllLines(f, StandardCharsets.UTF_8));
        l.addAll(at + 1, added);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < l.size(); i++) sb.append(l.get(i).replaceFirst("^\\{\"offset\":[0-9]+,", "{\"offset\":" + i + ",")).append('\n');
        Files.write(f, sb.toString().getBytes(StandardCharsets.UTF_8));
        ObjectNode m = (ObjectNode) Json.read(rec.resolve("manifest.json"));
        ((ObjectNode) m.get("digests")).put(topic + "/" + p + ".jsonl", Canonical.digestOf(Files.readAllBytes(f)));
        for (JsonNode b : m.get("batches")) {
            ObjectNode t = (ObjectNode) b.get("throughOffsets").get(topic);
            long v = t.get(Integer.toString(p)).longValue();
            if (v >= at) t.put(Integer.toString(p), v + added.size());
        }
        Json.write(rec.resolve("manifest.json"), m);
    }
}
