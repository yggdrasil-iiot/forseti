package yggdrasil.forseti.cli.gate;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.Main;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.*;

/** {@code forseti recordings compare}: the core gate's per-cut comparison of the core with the oracle on one recording, here on the
 *  committed smoke recordings, and the check of every committed live recording ({@code fixtures/live-recordings/<name>/}):
 *  {@code verify-capture --lock} against its capture lock, then {@code recordings compare} equal at every cut and its report the
 *  committed {@code recording.compare-report.json}, byte for byte. Needs the oracle ({@code -Dforseti.python}, default {@code python}). */
class RecordingCompareTest {
    static final Path ROOT = Path.of("..").toAbsolutePath().normalize();
    static final Path LIVE = ROOT.resolve("fixtures/live-recordings");
    static final String PYTHON = System.getProperty("forseti.python", "python");

    @TempDir Path tmp;

    record Ran(int exit, String out, String err) {}

    static Ran forseti(String... args) {
        ByteArrayOutputStream o = new ByteArrayOutputStream(), e = new ByteArrayOutputStream();
        int exit = Main.run(args, new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true, StandardCharsets.UTF_8));
        return new Ran(exit, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8));
    }

    @Test
    void theSmokeRecordingsEqualTheOracleAtEveryCutWithEveryInputDisposed() throws Exception {
        for (String name : List.of("smoke", "smoke-plc", "smoke-incident")) {
            Path out = tmp.resolve(name);
            Ran r = forseti("recordings", "compare", ROOT.resolve("fixtures/recordings").resolve(name).toString(), "--registry", ROOT.resolve("fixtures/registry").toString(),
                "--python", PYTHON, "--out", out.toString());
            assertEquals(0, r.exit(), name + ": " + r.out() + r.err());
            JsonNode rep = Json.read(out.resolve(RecordingCompare.REPORT));
            assertEquals(r.out(), Files.readString(out.resolve(RecordingCompare.REPORT), StandardCharsets.UTF_8), "the printed report is the written one");
            assertEquals("equal", rep.path("outcome").asText(), name);
            assertEquals(name, rep.path("recording").asText());
            assertTrue(rep.path("cuts").asLong() > 0, name);
            assertEquals(rep.path("cuts").asLong(), rep.path("cutsCompared").asLong(), name + ": every cut compared");
            assertTrue(rep.path("rowsCompared").asLong() > 0 && rep.path("dispositionsCompared").asLong() > 0, name);
            assertEquals(0, rep.path("differences").asLong(), name);
            assertEquals(0, rep.path("dispositionCoverage").path("inputsWithoutDisposition").asLong(), name);
            assertTrue(rep.path("dispositionCoverage").path("deliveries").asLong() > 0, name);
            assertEquals(0, rep.path("findings").size(), name);
            assertEquals("minimal", rep.path("groundTruth").path("scope").asText(), name);
            assertTrue(rep.path("accepted").asBoolean(), name);
            assertFalse(rep.path("acceptance").path("applies").asBoolean(), name + ": a synthetic recording is no live capture");
            String text = r.out();
            assertFalse(text.contains(ROOT.toString()) || text.contains(tmp.toString()) || text.contains("\\"), name + ": the report carries no path");
            assertTrue(Files.isRegularFile(out.resolve("core/cuts.json")), "--out keeps the harness run");
        }
    }

    /** Joining records (Q-wire event v2) put into the smoke recording, on a device beside station1's: the core and the oracle still agree
     *  at every cut, and every verdict, sample and W1 is the plain recording's. */
    @Test
    void joiningRecordsAreDisposedAlikeAndChangeNoVerdict() throws Exception {
        String device = "synthetic-site:line2:station1:joining1";
        Path plain = ROOT.resolve("fixtures/recordings/smoke"), rec = tmp.resolve("joining");
        try (Stream<Path> s = Files.walk(plain)) {
            for (Path f : s.toList()) { Path to = rec.resolve(plain.relativize(f).toString()); if (Files.isDirectory(f)) Files.createDirectories(to); else Files.copy(f, to); }
        }
        JsonNode cases = Json.read(ROOT.resolve("docs/contracts/upstream/q-wire-event-v2-cases.json"));
        String text = cases.get("governed_definition").textValue(), sha = Canonical.digestOf(text.getBytes(StandardCharsets.UTF_8));
        List<String> added = new ArrayList<>();
        Set<String> kinds = new TreeSet<>();
        for (JsonNode c : cases.get("messages")) {
            JsonNode props = c.get("metrics").get(0).path("properties");
            ObjectNode v = Json.object().put("edge", "edge-line2").put("device", device).put("birthPublishTs", 1794182400000L).put("bdSeq", 0).put("seq", added.size() % 256)
                .put("publishTs", 1794183000000L + added.size()).put("bridgeReceivedAt", 1794183000000L).put("definitionSha256", sha).put("group", "plant");
            v.set("sampleStream", props.path("sample_stream").path("value"));
            v.set("sampleSeq", props.path("sample_seq").path("value"));
            v.set("recordKind", props.path("record_kind").path("value"));
            for (JsonNode m : c.get("metrics")) {
                ObjectNode x = v.withArray("members").addObject().put("metric", m.get("name").textValue());
                x.set("value", m.path("is_null").asBoolean() ? com.fasterxml.jackson.databind.node.NullNode.instance : m.get("value"));
                // far beyond the recording: one of these in W1 would settle every visit at once
                if (m.has("timestamp")) x.put("sourceTs", m.get("timestamp").longValue() + 1_000_000_000_000L);
                x.set("type", m.get("type"));
            }
            // a record the parser refuses has no identity, which the gate's fold cannot read; JoiningDevicesTest covers those
            if (InputParser.read(new Inputs.Origin("ot.messages", 1, 0), device, v.toString().getBytes(StandardCharsets.UTF_8)).rejected()) continue;
            added.add("{\"offset\":0,\"timestamp\":null,\"key\":\"" + device + "\",\"headers\":{},\"value\":" + v + "}");
            kinds.add(c.get("expect").textValue());
        }
        assertEquals(Set.of("accepted", "malformed", "not-understood"), kinds);
        insert(rec, "ot.messages", 1, 100, added);
        insert(rec, "ot.sessions", 1, 0, List.of("{\"offset\":0,\"timestamp\":null,\"key\":\"" + device + "\",\"headers\":{},\"value\":{\"edge\":\"edge-line2\",\"device\":\"" + device
            + "\",\"birthPublishTs\":1794182400000,\"bdSeq\":0,\"kind\":\"session-down\",\"atSeq\":9,\"payload\":{\"from\":1794183010000,\"to\":null}}}"));
        ObjectNode manifest = (ObjectNode) Json.read(rec.resolve("manifest.json"));
        ((ObjectNode) manifest.get("definitions")).putObject(device).put("templateRef", "Test-JoiningResult").put("version", "1.0.0").put("sha256", sha);
        manifest.putObject("joiningDefinitions").put(device, text);
        Json.write(rec.resolve("manifest.json"), manifest);

        Path a = tmp.resolve("plain-out"), b = tmp.resolve("joining-out");
        for (Path[] x : new Path[][] {{plain, a}, {rec, b}}) {
            Ran r = forseti("recordings", "compare", x[0].toString(), "--registry", ROOT.resolve("fixtures/registry").toString(), "--python", PYTHON, "--out", x[1].toString());
            assertEquals(0, r.exit(), r.out() + r.err());
            JsonNode rep = Json.read(x[1].resolve(RecordingCompare.REPORT));
            assertEquals("equal", rep.path("outcome").asText());
            assertEquals(0, rep.path("dispositionCoverage").path("inputsWithoutDisposition").asLong());
            assertEquals(0, rep.path("findings").size(), r.out());
        }
        JsonNode ca = Json.read(a.resolve("core/cuts.json")).get("cuts"), cb = Json.read(b.resolve("core/cuts.json")).get("cuts");
        assertEquals(ca.size(), cb.size());
        for (int i = 0; i < ca.size(); i++) assertEquals(ca.get(i).get("perStation"), cb.get(i).get("perStation"), "W1 of cut " + ca.get(i).get("cutId"));
        List<String> va = verdicts(a), vb = verdicts(b);
        for (int i = 0; i < Math.min(va.size(), vb.size()); i++) assertEquals(va.get(i), vb.get(i));
        assertEquals(va.size(), vb.size());
    }

    /** Key and body of every work-record and sample row in topic order (the envelopes and the rulesDigest differ: they carry the
     *  pinned definitions). */
    private static List<String> verdicts(Path out) throws Exception {
        List<String> l = new ArrayList<>();
        try (Stream<Path> s = Files.walk(out.resolve("core"))) {
            for (Path f : s.filter(p -> p.toString().endsWith(".jsonl") && (p.toString().contains("forseti.work-records") || p.toString().contains("forseti.samples"))).sorted().toList())
                for (String line : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                    JsonNode n = Json.read(line.getBytes(StandardCharsets.UTF_8));
                    if (n.path("value").path("body") instanceof ObjectNode body) body.remove("rulesDigest");
                    if (n.path("value").has("body")) l.add(f.getParent().getFileName() + "/" + f.getFileName() + " " + n.get("key") + " " + n.get("value").get("body"));
                }
        }
        assertTrue(l.size() > 5000, "rows: " + l.size());
        return l;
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

    @Test
    void theReportIsTheSameBytesOnARerun() {
        Path rec = ROOT.resolve("fixtures/recordings/smoke");
        Ran a = forseti("recordings", "compare", rec.toString(), "--registry", ROOT.resolve("fixtures/registry").toString(), "--python", PYTHON);
        Ran b = forseti("recordings", "compare", rec.toString(), "--registry", ROOT.resolve("fixtures/registry").toString(), "--python", PYTHON,
            "--out", tmp.resolve("b").toString());
        assertEquals(0, a.exit(), a.err());
        assertEquals(0, b.exit(), b.err());
        assertEquals(a.out(), b.out());
    }

    @Test
    void usageAndInputErrorsExitTwo() throws Exception {
        assertEquals(2, forseti("recordings", "compare").exit());
        assertEquals(2, forseti("recordings", "compare", "--out", tmp.toString()).exit());
        Files.writeString(tmp.resolve("x"), "x");
        Ran full = forseti("recordings", "compare", ROOT.resolve("fixtures/recordings/smoke").toString(), "--registry", ROOT.resolve("fixtures/registry").toString(),
            "--out", tmp.toString());
        assertEquals(2, full.exit());
        assertTrue(full.err().contains("not empty"), full.err());
        assertEquals(2, forseti("recordings", "compare", tmp.resolve("missing").toString()).exit());
        assertEquals(2, forseti("recordings", "compare", ROOT.resolve("fixtures/recordings/smoke").toString(), "--seed", "1").exit());
    }

    /** Every committed live recording: its capture lock verifies, the core equals the oracle at every cut with every input disposed,
     *  the ground truth holds, its visits are accepted against its injections, and the report is the committed one. With no committed
     *  live recording yet (the directory missing or empty) there is nothing to check. */
    @Test
    void everyCommittedLiveRecordingVerifiesAgainstItsLockAndEqualsTheOracle() throws Exception {
        List<Path> dirs = List.of();
        if (Files.isDirectory(LIVE)) try (Stream<Path> s = Files.list(LIVE)) { dirs = s.filter(Files::isDirectory).sorted().toList(); }
        if (dirs.isEmpty()) System.out.println("no committed live recording in " + ROOT.relativize(LIVE));
        Path registry = ROOT.resolve("fixtures/live/registry");
        for (Path d : dirs) {
            long t = System.nanoTime();
            Ran v = forseti("recordings", "verify-capture", d.resolve("recording").toString(), "--lock", d.resolve("recording.capture-lock.json").toString(),
                "--registry", registry.toString());
            assertEquals(0, v.exit(), d.getFileName() + " verify-capture: " + v.err());
            long verifyMs = (System.nanoTime() - t) / 1_000_000;
            t = System.nanoTime();
            Ran c = forseti("recordings", "compare", d.resolve("recording").toString(), "--registry", registry.toString(), "--python", PYTHON);
            assertEquals(0, c.exit(), d.getFileName() + " compare: " + c.out() + c.err());
            JsonNode rep = Json.read(c.out().getBytes(StandardCharsets.UTF_8));
            assertTrue(rep.path("accepted").asBoolean() && rep.path("acceptance").path("applies").asBoolean(), d.getFileName() + ": a live capture, accepted");
            assertEquals(Files.readString(d.resolve("recording.compare-report.json"), StandardCharsets.UTF_8), c.out(), d.getFileName() + ": the committed compare report");
            System.out.println("live recording " + d.getFileName() + ": verify-capture " + verifyMs + " ms, compare " + (System.nanoTime() - t) / 1_000_000 + " ms");
        }
    }
}
