package yggdrasil.forseti.cli.gate;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.recording.Recording;
import yggdrasil.forseti.cli.replay.CutBarrierRecord;
import yggdrasil.forseti.cli.replay.ReplayEngine;
import yggdrasil.forseti.cli.replay.ReplayInput;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

/** The parts of the live replay of test F1-06 that need no engine and no broker: the pre-registered reference ({@link LiveReference})
 *  of the committed captures, its determinism and its independence from anything a run writes; the cut lists of the engine (its committed
 *  progress), the oracle (its run record) and their check against the reference on hand-written journals ({@link LiveCuts}), with the
 *  three negative controls; and {@link LiveReplay}'s order (the reference is written and its SHA-256 recorded before the engine is
 *  opened), its usage errors, and a run that crashed, which never passes and never holds a control. */
class LiveReplayTest {
    static final Path ROOT = CoreGateTest.ROOT;
    static final Path LIVE = ROOT.resolve("fixtures/live-recordings");
    static final Path LIVE_REGISTRY = ROOT.resolve("fixtures/live/registry");
    static final Path SMOKE = ROOT.resolve("fixtures/recordings/smoke");
    static final Path REGISTRY = ROOT.resolve("fixtures/registry");

    @TempDir Path tmp;

    /** A capture directory ({@code <dir>/recording}) holding a copy of {@code recording}. */
    static Path capture(Path recording, Path dir) throws IOException {
        Path to = dir.resolve("recording");
        try (Stream<Path> s = Files.walk(recording)) {
            for (Path p : s.toList()) {
                Path t = to.resolve(recording.relativize(p).toString());
                if (Files.isDirectory(p)) Files.createDirectories(t); else Files.copy(p, t);
            }
        }
        return dir;
    }

    // --- the reference ---------------------------------------------------------------------------------------------------------

    @Test void theReferenceOfTheBridgeHoldCaptureIsDeterministicPathFreeAndCountsItsLateRecords() throws Exception {
        Path cap = LIVE.resolve("bridge-hold");
        ObjectNode a = LiveReference.derive(cap, LIVE_REGISTRY), b = LiveReference.derive(cap, LIVE_REGISTRY);
        assertArrayEquals(LiveReference.bytes(a), LiveReference.bytes(b), "the same capture and registry give the same reference");
        String text = new String(LiveReference.bytes(a), StandardCharsets.UTF_8);
        assertFalse(text.contains(ROOT.toString()) || text.contains("\\"), "the reference carries no path");
        assertEquals(LiveReference.KIND, a.path("kind").asText());
        assertEquals("bridge-hold", a.path("recording").asText(), "the capture's name");
        assertEquals("baseline", a.path("manifestName").asText(), "the name its manifest gives the capture's scenario");

        Recording rec = Recording.open(LiveReference.recordingOf(cap));
        List<Long> batches = new ArrayList<>();
        for (Recording.Batch x : rec.batches()) batches.add(x.cutId());
        assertEquals(batches, LiveCuts.longs(a.path("cutIds")), "the full cut list is the batch manifest's");
        assertEquals(batches.size(), a.path("cuts").size());
        assertTrue(batches.size() >= 3);
        // every partition's counts add up to its converted records, its last through-offset is its last record
        a.path("converted").path("partitions").fields().forEachRemaining(e -> {
            long sum = 0, last = -1;
            for (JsonNode c : a.path("cuts")) { sum += c.path("partitions").path(e.getKey()).path("count").asLong(); last = c.path("partitions").path(e.getKey()).path("through").asLong(); }
            assertEquals(e.getValue().path("records").asLong(), sum, e.getKey());
            assertEquals(e.getValue().path("records").asLong() - 1, last, e.getKey());
            JsonNode seg = a.path("correspondence").path(e.getKey());
            assertEquals(e.getValue().path("records").asLong() == 0 ? 0 : 1, seg.size(), e.getKey());
        });
        // the subscription of the dedicated bridge-hold routing, the mapping the manifest pins
        assertEquals("[1,2,3,4,5]", a.path("subscribed").path("ot.messages").toString());
        assertEquals("[0,1,2]", a.path("subscribed").path("mfg.occupancy").toString());
        assertEquals("[0,1,2,3,4,5]", a.path("subscribed").path("quality.incidents").toString());
        assertEquals(rec.manifest().path("rule").path("releaseId").asText(), a.path("mapping").path("releaseId").asText());
        assertEquals(rec.routing().routingDigest(), a.path("mapping").path("routingDigest").asText());
        assertEquals(64, a.path("mapping").path("headSha256").asText().length());
        assertEquals(64, a.path("mapping").path("releaseSha256").asText().length());
        // the original: the manifest's and every file's raw SHA-256, the capture lock's
        assertEquals(Canonical.digestOf(Files.readAllBytes(LiveReference.recordingOf(cap).resolve(Recording.MANIFEST))), a.path("original").path("manifestSha256").asText());
        assertEquals(Canonical.digestOf(Files.readAllBytes(LiveReference.lockOf(cap))), a.path("original").path("captureLockSha256").asText());
        assertEquals(rec.digests().size(), a.path("original").path("files").size());
        // the held-back bridge delivers late records; no capture holds a correction
        assertEquals(11405, a.path("categories").path("late").asLong());
        assertEquals(0, a.path("categories").path("correction").asLong());
        assertEquals(30000, a.path("categories").path("lateAfterMs").asLong());
    }

    @Test void noCommittedCaptureHoldsACorrectionAndOnlyBridgeHoldHoldsLateRecords() throws Exception {
        List<String> names;
        try (Stream<Path> s = Files.list(LIVE)) { names = s.map(p -> p.getFileName().toString()).sorted().toList(); }
        assertEquals(8, names.size(), names.toString());
        for (String n : names) {
            JsonNode c = LiveReference.derive(LIVE.resolve(n), LIVE_REGISTRY).path("categories");
            assertEquals(0, c.path("correction").asLong(), n);
            assertEquals(n.equals("bridge-hold"), c.path("late").asLong() > 0, n + " " + c);
            assertTrue(c.path("normal").asLong() > 0, n);
        }
    }

    @Test void theReferenceIgnoresEverythingARunWritesAndRefusesAChangedCapture() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap"));
        byte[] before = LiveReference.bytes(LiveReference.derive(cap, REGISTRY));
        // what a run writes beside or into the capture directory changes nothing
        Files.writeString(cap.resolve("run.json"), "{\"runId\":\"x\"}");
        Files.writeString(cap.resolve("recording.compare-report.json"), "{\"outcome\":\"different\"}");
        Path journals = Files.createDirectories(cap.resolve("run/journals/forseti.work-records"));
        Files.writeString(journals.resolve("0.jsonl"), "{\"key\":null,\"value\":{\"type\":\"progress\",\"cutId\":99}}\n");
        Files.writeString(cap.resolve(ReplayGate.ORACLE_RECORD), "{\"cuts\":[1]}");
        Files.writeString(cap.resolve("cuts.json"), "{\"cuts\":[]}");
        assertArrayEquals(before, LiveReference.bytes(LiveReference.derive(cap, REGISTRY)), "a run's outputs are no input of the reference");
        // a changed record is refused (its file no longer has the manifest's digest)
        Path f = cap.resolve("recording/ot.messages/1.jsonl");
        byte[] b = Files.readAllBytes(f);
        b[b.length / 2] = (byte) (b[b.length / 2] == '1' ? '2' : '1');
        Files.write(f, b);
        assertThrows(RuntimeException.class, () -> LiveReference.derive(cap, REGISTRY));
    }

    @Test void theRecordedShaIsCheckedOnRead() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap"));
        ObjectNode r = LiveReference.derive(cap, REGISTRY);
        Path file = tmp.resolve("out").resolve(LiveReference.FILE);
        String sha = LiveReference.write(file, r);
        assertEquals(sha + "\n", Files.readString(file.resolveSibling(LiveReference.SHA_FILE)));
        assertEquals(Canonical.digestOf(Files.readAllBytes(file)), sha);
        assertArrayEquals(LiveReference.bytes(r), Json.pretty(LiveReference.read(file, sha)));
        assertThrows(IllegalArgumentException.class, () -> LiveReference.read(file, "0".repeat(64)));
        Files.writeString(file, Files.readString(file).replace("\"cutIds\"", "\"cutIds\" "));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> LiveReference.read(file, sha));
        assertTrue(e.getMessage().contains("was recorded"), e.getMessage());
    }

    @Test void theConversionIsTheRecordedKeyHeadersAndValueAndRefusesTheBarrierHeader() throws Exception {
        Recording rec = Recording.open(SMOKE);
        try (Recording.Reader r = rec.reader("ot.messages", 1)) {
            Recording.Line l = r.next();
            ReplayInput in = ReplayInput.of(l);
            assertArrayEquals(Recording.valueBytes(l.bytes()), in.value());
            assertEquals(l.record().key(), in.key() == null ? null : new String(in.key(), StandardCharsets.UTF_8));
            assertEquals(l.record().headers() == null ? 0 : l.record().headers().size(), in.headers().size());
        }
        ObjectNode line = Json.object().put("offset", 0).putNull("timestamp").put("key", "k");
        line.putObject("headers").put(CutBarrierRecord.TYPE_HEADER, CutBarrierRecord.TYPE);
        line.putObject("value").put("a", 1);
        byte[] bytes = Canonical.bytes(line);
        Recording.Record record = new Recording.Record(0, null, "k", line.get("headers"), line.get("value"));
        assertThrows(IllegalArgumentException.class, () -> ReplayInput.of(new Recording.Line(record, bytes)));
    }

    // --- the cut lists and the controls on hand-written journals -------------------------------------------------------------

    static final String MSG = "ot.messages/1", INC = "quality.incidents/0";
    static final long[][] THROUGH = {{4, -1}, {9, 0}, {9, 2}, {15, 2}};   // per cut 1..4: ot.messages/1, quality.incidents/0

    /** A reference of cuts 1..4 on {@link #MSG} and {@link #INC}. */
    static ObjectNode reference() {
        ObjectNode r = Json.object().put("kind", LiveReference.KIND);
        ArrayNode ids = r.putArray("cutIds"), cuts = r.putArray("cuts");
        long[] prev = {-1, -1};
        for (int k = 0; k < THROUGH.length; k++) {
            ids.add(k + 1);
            ObjectNode p = cuts.addObject().put("cutId", k + 1).putObject("partitions");
            String[] names = {MSG, INC};
            for (int i = 0; i < 2; i++) { p.putObject(names[i]).put("through", THROUGH[k][i]).put("count", THROUGH[k][i] - prev[i]); prev[i] = THROUGH[k][i]; }
        }
        return r;
    }

    /** A run directory whose committed journals hold, at every cut, a stage-1 progress (station writer and reject collector) naming the
     *  message partition's boundary and a stage-2 progress naming the incident partition's. */
    Path journals(String name, long[][] through, long skipCutOnRejects) throws IOException {
        Path run = tmp.resolve(name);
        for (int k = 0; k < through.length; k++) {
            long cut = k + 1;
            ObjectNode s1 = Json.object().put("type", "progress").put("cutId", cut);
            s1.putArray("barrierRefs").addObject().put("cutId", cut).put("throughOffset", through[k][0]).putObject("origin").put("topic", "ot.messages").put("partition", 1);
            line(run, "forseti.work-records", 0, s1);
            if (cut != skipCutOnRejects) line(run, "forseti.dispositions-stage1", 6, s1);
            ObjectNode s2 = Json.object().put("type", "progress").put("cutId", cut);
            s2.putArray("incidentOffsets").addObject().put("cutId", cut).put("partition", 0).put("throughOffset", through[k][1]);
            line(run, "forseti.affected", 0, s2);
            line(run, "forseti.dispositions-stage2", 6, s2);
            // a business row between progress records is not progress
            line(run, "forseti.work-records", 0, Json.object().put("status", "progress"));
        }
        return run;
    }

    static void line(Path run, String topic, int p, ObjectNode value) throws IOException {
        ObjectNode l = Json.object();
        l.putNull("key");
        l.set("value", value);
        Path f = run.resolve("journals").resolve(topic).resolve(p + ".jsonl");
        Files.createDirectories(f.getParent());
        Files.write(f, (Canonical.utf8(Canonical.bytes(l)) + "\n").getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    /** The oracle's run record of cuts 1..4 with {@code through}'s ranges. */
    static ObjectNode oracleRun(long[][] through) {
        ObjectNode o = Json.object();
        ArrayNode cuts = o.putArray("cuts");
        ObjectNode ranges = o.putObject("offsetRanges");
        long[] prev = {-1, -1};
        for (int k = 0; k < through.length; k++) {
            cuts.add(k + 1);
            ObjectNode c = ranges.putObject(Integer.toString(k + 1));
            c.putObject("ot.messages").putArray("1").add(prev[0] + 1).add(through[k][0] + 1);
            c.putObject("quality.incidents").putArray("0").add(prev[1] + 1).add(through[k][1] + 1);
            prev[0] = through[k][0]; prev[1] = through[k][1];
        }
        return o;
    }

    static final List<Long> ALL = List.of(1L, 2L, 3L, 4L);

    @Test void theThreeListsAndEveryBoundaryAgreeOnAFaithfulRun() throws Exception {
        LiveCuts.Side ref = LiveCuts.reference(reference());
        LiveCuts.Side eng = LiveCuts.engine("flink", journals("run", THROUGH, -1));
        LiveCuts.Side ora = LiveCuts.oracle(oracleRun(THROUGH), ALL);
        assertEquals(ALL, eng.cutIds());
        assertEquals(Map.of(MSG, 9L, INC, 0L), eng.through().get(2L));
        assertEquals(6L, eng.count(4, MSG));
        assertEquals(2L, ora.count(3, INC));
        ObjectNode check = LiveCuts.check(ref, eng, ora);
        assertTrue(LiveCuts.holds(check), check.toString());
        assertEquals(2L * 2 * 4, check.path("boundariesChecked").asLong(), "two sides, two partitions, four cuts");
        assertEquals("[1,2,3,4]", check.path("lists").path("flink").toString());
        assertEquals("[1,2,3,4]", check.path("lists").path("oracle").toString());
        assertFalse(LiveCuts.controlProblems(check, ref, 2, List.of("flink")).isEmpty(), "a run that holds is no control failure");
    }

    @Test void eachControlFailsWithTheRemovedCutMissingFromExactlyItsSides() throws Exception {
        LiveCuts.Side ref = LiveCuts.reference(reference());
        long k = LiveCuts.defaultDrop(ref);
        assertEquals(3, k, "the middle cut of four");
        for (String control : LiveCuts.controls("flink")) {
            List<String> sides = LiveCuts.sidesOf(control, "flink");
            LiveCuts.Side eng = LiveCuts.engine("flink", journals("run-" + control, THROUGH, -1));
            LiveCuts.Side ora = LiveCuts.oracle(oracleRun(THROUGH), ALL);
            if (sides.contains("flink")) eng = LiveCuts.drop(eng, k);
            if (sides.contains("oracle")) ora = LiveCuts.drop(ora, k);
            ObjectNode check = LiveCuts.check(ref, eng, ora);
            assertFalse(LiveCuts.holds(check), control);
            assertEquals("[3]", check.path("missingCutIds").toString(), control);
            assertEquals(sides.toString().replace(" ", ""), check.path("listProblems").get(0).path("missingFrom").toString().replace("\"", ""), control);
            assertEquals(List.of(), LiveCuts.controlProblems(check, ref, k, sides), control + " " + check);
            // the same check read as another control is not that control's failure
            for (String other : LiveCuts.controls("flink"))
                if (!other.equals(control)) assertFalse(LiveCuts.controlProblems(check, ref, k, LiveCuts.sidesOf(other, "flink")).isEmpty(), control + " as " + other);
            assertFalse(LiveCuts.controlProblems(check, ref, 2, sides).isEmpty(), control + " with another cut");
        }
        assertEquals(List.of("drop-cut-flink", "drop-cut-oracle", "drop-cut-both"), LiveCuts.controls("flink"));
        assertThrows(IllegalArgumentException.class, () -> LiveCuts.sidesOf("drop-cut-core", "flink"));
        assertThrows(IllegalArgumentException.class, () -> LiveCuts.defaultDrop(LiveCuts.reference(Json.object())));
    }

    @Test void aWrongBoundaryAMissingWriterOrAnExtraCutFailsAndIsNoControlFailure() throws Exception {
        LiveCuts.Side ref = LiveCuts.reference(reference());
        // the engine's barrier of cut 2 one record further: through and count wrong at 2, count wrong at 3
        long[][] shifted = {{4, -1}, {10, 0}, {9, 2}, {15, 2}};
        ObjectNode check = LiveCuts.check(ref, LiveCuts.engine("flink", journals("shifted", shifted, -1)), LiveCuts.oracle(oracleRun(THROUGH), ALL));
        assertFalse(LiveCuts.holds(check));
        assertTrue(check.path("listsEqual").asBoolean());
        Set<String> kinds = new TreeSet<>();
        for (JsonNode b : check.path("boundaryProblems")) kinds.add(b.path("cutId").asLong() + " " + b.path("kind").asText() + " " + b.path("side").asText());
        assertEquals(Set.of("2 through flink", "2 count flink", "3 count flink"), kinds);
        // a writer that committed no progress of cut 2 (the reject collector) is a problem of the engine's side
        check = LiveCuts.check(ref, LiveCuts.engine("flink", journals("gap", THROUGH, 2)), LiveCuts.oracle(oracleRun(THROUGH), ALL));
        assertFalse(LiveCuts.holds(check));
        assertTrue(check.path("sideProblems").toString().contains("forseti.dispositions-stage1/6 committed no progress of the cuts [2]"), check.toString());
        // a reject collector without any progress
        Path noRejects = journals("no-rejects", THROUGH, -1);
        CoreGate.delete(noRejects.resolve("journals/forseti.dispositions-stage2"));
        check = LiveCuts.check(ref, LiveCuts.engine("flink", noRejects), LiveCuts.oracle(oracleRun(THROUGH), ALL));
        assertTrue(check.path("sideProblems").toString().contains("the reject collector forseti.dispositions-stage2/6 committed no progress"), check.toString());
        // the oracle evaluated a cut the gate did not receive from its stream, or an extra cut
        LiveCuts.Side ora = LiveCuts.oracle(oracleRun(THROUGH), List.of(1L, 2L, 3L));
        assertFalse(ora.problems().isEmpty());
        long[][] five = {{4, -1}, {9, 0}, {9, 2}, {15, 2}, {16, 2}};
        check = LiveCuts.check(ref, LiveCuts.engine("flink", journals("five", five, -1)), LiveCuts.oracle(oracleRun(THROUGH), ALL));
        assertFalse(LiveCuts.holds(check));
        assertEquals(5, check.path("listProblems").get(0).path("cutId").asLong());
        assertEquals("[\"flink\"]", check.path("listProblems").get(0).path("extraIn").toString());
        assertFalse(LiveCuts.controlProblems(check, ref, 3, List.of("flink")).isEmpty());
        // no journal at all
        check = LiveCuts.check(ref, LiveCuts.engine("flink", tmp.resolve("none")), LiveCuts.oracle(null, List.of()));
        assertFalse(LiveCuts.holds(check));
        assertEquals("[1,2,3,4]", check.path("missingCutIds").toString());
    }

    // --- the report and the control check of the CI job ------------------------------------------------------------------------

    static final String PYTHON = System.getProperty("forseti.python", "python");

    /** A finished run as the engine-neutral path leaves it, on a faithful engine: committed journals whose progress names every cut of
     *  {@code ref} with its boundaries (stage-1 and reject-collector progress for the input partitions, stage-2 progress for the incident
     *  partitions), the oracle's run record of the same cuts, a comparison with every cut compared and no difference, clean integrity,
     *  every replay finding empty. */
    ReplayGate.LiveMade faithful(JsonNode ref, String name) throws IOException {
        Path work = Files.createDirectories(tmp.resolve(name)), run = work.resolve("run");
        ObjectNode oracle = Json.object();
        ArrayNode oc = oracle.putArray("cuts");
        ObjectNode ranges = oracle.putObject("offsetRanges");
        Map<String, Long> prev = new HashMap<>();
        Scenarios.Run r = new Scenarios.Run();
        r.name = name;
        r.label = name;
        r.tally = new Comparison.Tally();
        for (JsonNode c : ref.path("cuts")) {
            long k = c.path("cutId").asLong();
            ObjectNode s1 = Json.object().put("type", "progress").put("cutId", k), s2 = Json.object().put("type", "progress").put("cutId", k);
            ArrayNode refs = s1.putArray("barrierRefs"), inc = s2.putArray("incidentOffsets");
            ObjectNode cr = ranges.putObject(Long.toString(k));
            c.path("partitions").fields().forEachRemaining(e -> {
                String[] tp = e.getKey().split("/");
                long through = e.getValue().path("through").asLong(), before = prev.getOrDefault(e.getKey(), -1L);
                if (tp[0].equals("quality.incidents")) inc.addObject().put("cutId", k).put("partition", Integer.parseInt(tp[1])).put("throughOffset", through);
                else refs.addObject().put("cutId", k).put("throughOffset", through).putObject("origin").put("topic", tp[0]).put("partition", Integer.parseInt(tp[1]));
                (cr.has(tp[0]) ? (ObjectNode) cr.get(tp[0]) : cr.putObject(tp[0])).putArray(tp[1]).add(before + 1).add(through + 1);
                prev.put(e.getKey(), through);
            });
            line(run, "forseti.work-records", 0, s1);
            line(run, "forseti.dispositions-stage1", 6, s1);
            line(run, "forseti.affected", 0, s2);
            line(run, "forseti.dispositions-stage2", 6, s2);
            oc.add(k);
            r.tally.cuts++;
            r.tally.rowsCompared += 3;
            r.tally.comparedIds.add(k);
        }
        Json.write(work.resolve(ReplayGate.ORACLE_RECORD), oracle);
        r.journals = run;
        r.fold = new RunFold(run, Journals.RULES_DIGEST, 1, false);
        r.measures = new Integrity.Measures(0, null, 0, 0, 10);
        r.outcome = new Expectations.Outcome();
        r.replay = Json.object();
        Json.putSafe(r.replay.putObject("R-BARRIER-REFS"), "count", 0).put("describe", "");
        return new ReplayGate.LiveMade(r, work, Json.JSON.createArrayNode(), Json.object());
    }

    /** Writes {@code report} as the gate writes it and runs the CI check on it; returns the check's exit code. */
    int checkScript(ObjectNode report, int exit, String control, String sha) throws Exception {
        Path f = tmp.resolve("report-" + System.nanoTime() + ".json");
        Files.write(f, Json.pretty(report));
        List<String> cmd = new ArrayList<>(List.of(PYTHON, "-I", ROOT.resolve("scripts/check-control-report.py").toString(), f.toString(), Integer.toString(exit), control, "live"));
        if (sha != null) cmd.addAll(List.of("--reference-sha256", sha));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String text = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int rc = p.waitFor();
        assertTrue(text.startsWith("live replay " + control + ": "), text);
        return rc;
    }

    @Test void aFaithfulRunPassesEachControlFailsAsIntendedAndTheCiCheckAcceptsExactlyThose() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap")), out = Files.createDirectories(tmp.resolve("out"));
        ObjectNode ref = LiveReference.derive(cap, REGISTRY);
        String sha = LiveReference.write(out.resolve(LiveReference.FILE), ref);
        long k = LiveCuts.defaultDrop(LiveCuts.reference(ref));

        ObjectNode pass = LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, faithful(ref, "pass"), null, null, List.of(), null);
        assertTrue(pass.path("passed").asBoolean(), pass.toString());
        assertEquals(ref.path("cutIds").size(), pass.path("comparison").path("cutsCompared").asLong());
        assertEquals("[]", pass.path("cuts").path("missingCutIds").toString());
        for (String c : List.of("duplicates", "attribution", "impactSet", "deletions", "corrections", "oracleStream"))
            assertEquals(0, pass.path("comparison").path("differencesByCategory").path(c).asLong(), c);
        assertEquals(0, checkScript(pass, 0, "none", sha));
        assertEquals(1, checkScript(pass, 0, "none", "0".repeat(64)), "another registered reference");
        assertEquals(1, checkScript(pass, 1, "none", sha), "a passing report with exit 1");
        assertEquals(1, checkScript(pass, 1, "drop-cut-flink", sha), "a report without a control is no control run");

        for (String control : LiveCuts.controls("flink")) {
            List<String> sides = LiveCuts.sidesOf(control, "flink");
            ObjectNode rep = LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, faithful(ref, control), null, control, sides, k);
            assertFalse(rep.path("passed").asBoolean(), control);
            assertTrue(rep.path("control").path("held").asBoolean(), control + " " + rep.path("control"));
            assertEquals("[" + k + "]", rep.path("cuts").path("missingCutIds").toString(), control);
            assertFalse(rep.path("criteria").path("cut-lists-and-boundaries").asBoolean(), control);
            assertEquals(0, checkScript(rep, 1, control, sha), control);
            assertEquals(1, checkScript(rep, 0, control, sha), control + " with exit 0");
            assertEquals(1, checkScript(rep, 1, "none", sha), control + " read as the replay");
            for (String other : LiveCuts.controls("flink")) if (!other.equals(control)) assertEquals(1, checkScript(rep, 1, other, sha), control + " as " + other);
            // the same control with a content difference beside it does not hold: the control touches the cut lists only
            ReplayGate.LiveMade dirty = faithful(ref, control + "-dirty");
            dirty.run().tally.difference(RunFold.SAMPLES, "a sample differs");
            ObjectNode d = LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, dirty, null, control, sides, k);
            assertFalse(d.path("control").path("held").asBoolean(), control);
            assertEquals(1, d.path("comparison").path("differencesByCategory").path("attribution").asLong());
            assertEquals(1, checkScript(d, 1, control, sha), control + " dirty");
            // a crashed run never holds a control
            ObjectNode crashed = LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, null, "crashed: no broker", control, sides, k);
            assertFalse(crashed.path("control").path("held").asBoolean(), control);
            assertEquals(1, checkScript(crashed, 1, control, sha), control + " crashed");
        }

        // a deletion (a key the core lacks), a duplicate disposition and a changed reference all fail the replay
        ReplayGate.LiveMade del = faithful(ref, "deletion");
        del.run().tally.difference(RunFold.WR, "cut 1 forseti.work-records k: only in the oracle");
        del.run().tally.presenceDifferences.merge("oracle-only", 1L, Long::sum);
        ObjectNode dr = LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, del, null, null, List.of(), null);
        assertFalse(dr.path("passed").asBoolean());
        assertEquals(1, dr.path("comparison").path("differencesByCategory").path("deletions").asLong());
        assertEquals(1, checkScript(dr, 1, "none", sha));
        ReplayGate.LiveMade dup = faithful(ref, "duplicate");
        dup.run().tally.difference(RunFold.LEDGER1, "cut 1 forseti.dispositions-stage1 g: only in the core");
        assertEquals(1, LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, dup, null, null, List.of(), null).path("comparison").path("differencesByCategory").path("duplicates").asLong());
        Files.writeString(out.resolve(LiveReference.FILE), Files.readString(out.resolve(LiveReference.FILE)) + " ");
        ObjectNode changed = LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, faithful(ref, "changed"), null, null, List.of(), null);
        assertFalse(changed.path("passed").asBoolean());
        assertFalse(changed.path("criteria").path("reference-unchanged").asBoolean());
        // a replay without a compared cut does not pass
        ReplayGate.LiveMade none = faithful(ref, "none");
        none.run().tally.cuts = 0;
        assertFalse(LiveReplay.report("flink", ref, sha, out, cap, REGISTRY, none, null, null, List.of(), null).path("criteria").path("compared").asBoolean());
    }

    // --- the command ---------------------------------------------------------------------------------------------------------

    record Ran(int exit, String out, String err) {}

    Ran live(java.util.function.Function<Map<String, String>, ReplayEngine> open, String... args) {
        Map<String, String> flags = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i += 2) flags.put(args[i].substring(2), args[i + 1]);
        ByteArrayOutputStream o = new ByteArrayOutputStream(), e = new ByteArrayOutputStream();
        int exit = LiveReplay.main("flink", flags, "test", open, new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true, StandardCharsets.UTF_8));
        return new Ran(exit, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8));
    }

    @Test void theReferenceIsWrittenBeforeTheEngineOpensAndACrashedRunNeitherPassesNorHoldsAControl() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap")), out = tmp.resolve("out");
        String expected = Canonical.digestOf(LiveReference.bytes(LiveReference.derive(cap, REGISTRY)));
        List<String> seen = new ArrayList<>();
        java.util.function.Function<Map<String, String>, ReplayEngine> open = flags -> {
            Path ref = out.resolve(LiveReference.FILE);
            try { seen.add(Files.isRegularFile(ref) ? Canonical.digestOf(Files.readAllBytes(ref)) : "absent"); } catch (IOException x) { throw new RuntimeException(x); }
            throw new IllegalStateException("no broker in this test");
        };
        for (String control : new String[] {null, "drop-cut-flink", "drop-cut-oracle", "drop-cut-both"}) {
            List<String> args = new ArrayList<>(List.of("--live-recording", cap.toString(), "--registry", REGISTRY.toString(), "--out", out.toString()));
            if (control != null) args.addAll(List.of("--negative-control", control));
            Ran r = live(open, args.toArray(String[]::new));
            assertEquals(1, r.exit(), r.out() + r.err());
            assertTrue(r.out().startsWith("reference " + expected), r.out());
            assertEquals(expected, seen.get(seen.size() - 1), "the reference is on disk, with its recorded SHA-256, when the engine is opened");
            assertEquals(expected + "\n", Files.readString(out.resolve(LiveReference.SHA_FILE)));
            JsonNode rep = Json.read(out.resolve(LiveReplay.REPORT));
            assertEquals(LiveReplay.KIND, rep.path("kind").asText());
            assertFalse(rep.path("passed").asBoolean());
            assertTrue(rep.path("crash").asText().contains("no broker"), rep.toString());
            assertFalse(rep.path("criteria").path("run-finished").asBoolean());
            assertTrue(rep.path("criteria").path("reference-unchanged").asBoolean());
            assertEquals(expected, rep.path("reference").path("sha256").asText());
            String text = Files.readString(out.resolve(LiveReplay.REPORT));
            assertFalse(text.contains(ROOT.toString()) || text.contains(tmp.toString()), "the report carries no path");
            if (control != null) {
                assertEquals(control, rep.path("control").path("name").asText());
                assertEquals(LiveCuts.defaultDrop(LiveCuts.reference(LiveReference.derive(cap, REGISTRY))), rep.path("control").path("droppedCutId").asLong());
                assertTrue(rep.path("control").path("problems").size() > 0);
                assertFalse(rep.path("control").path("held").asBoolean(), "a crash never counts as the intended failure");
            }
        }
        assertEquals(4, seen.size());
    }

    @Test void aRegisteredReferenceMustKeepItsShaAndBeTheCapturesOwn() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap")), pre = tmp.resolve("pre"), out = tmp.resolve("out");
        String sha = LiveReference.write(pre.resolve(LiveReference.FILE), LiveReference.derive(cap, REGISTRY));
        java.util.function.Function<Map<String, String>, ReplayEngine> open = flags -> { throw new IllegalStateException("no broker in this test"); };
        String[] base = {"--live-recording", cap.toString(), "--registry", REGISTRY.toString(), "--out", out.toString()};
        Ran r = live(open, concat(base, "--reference", pre.resolve(LiveReference.FILE).toString(), "--reference-sha256", sha));
        assertEquals(1, r.exit(), r.err());
        assertEquals(sha + "\n", Files.readString(out.resolve(LiveReference.SHA_FILE)));
        assertEquals(2, live(open, concat(base, "--reference", pre.resolve(LiveReference.FILE).toString(), "--reference-sha256", "0".repeat(64))).exit());
        assertEquals(2, live(open, concat(base, "--reference", pre.resolve(LiveReference.FILE).toString())).exit(), "a reference without its SHA-256");
        // a reference of another capture (one more cut listed) is refused even with its own SHA-256
        ObjectNode other = (ObjectNode) Json.read(pre.resolve(LiveReference.FILE));
        ((ArrayNode) other.get("cutIds")).add(999);
        String otherSha = LiveReference.write(tmp.resolve("other").resolve(LiveReference.FILE), other);
        Ran x = live(open, concat(base, "--reference", tmp.resolve("other").resolve(LiveReference.FILE).toString(), "--reference-sha256", otherSha));
        assertEquals(2, x.exit());
        assertTrue(x.err().contains("is not the reference of"), x.err());
    }

    @Test void theLiveReferenceCommandRegistersTheReferenceTheGateDerives() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap")), file = tmp.resolve("pre").resolve(LiveReference.FILE);
        ByteArrayOutputStream o = new ByteArrayOutputStream(), e = new ByteArrayOutputStream();
        int exit = yggdrasil.forseti.cli.Main.run(new String[] {"recordings", "live-reference", cap.toString(), "--registry", REGISTRY.toString(), "--out", file.toString()},
            new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true, StandardCharsets.UTF_8));
        assertEquals(0, exit, e.toString(StandardCharsets.UTF_8));
        String sha = o.toString(StandardCharsets.UTF_8).trim();
        assertEquals(Canonical.digestOf(Files.readAllBytes(file)), sha);
        assertEquals(sha + "\n", Files.readString(file.resolveSibling(LiveReference.SHA_FILE)));
        assertArrayEquals(LiveReference.bytes(LiveReference.derive(cap, REGISTRY)), Files.readAllBytes(file));
        assertEquals(2, yggdrasil.forseti.cli.Main.run(new String[] {"recordings", "live-reference", tmp.resolve("none").toString(), "--out", file.toString()},
            new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true, StandardCharsets.UTF_8)));
    }

    @Test void usageErrors() throws Exception {
        Path cap = capture(SMOKE, tmp.resolve("cap"));
        java.util.function.Function<Map<String, String>, ReplayEngine> open = flags -> { throw new AssertionError("a usage error opens no engine"); };
        String[] base = {"--live-recording", cap.toString(), "--registry", REGISTRY.toString(), "--out", tmp.resolve("out").toString()};
        assertEquals(2, live(open, concat(base, "--negative-control", "drop-cut-engine")).exit());
        assertEquals(2, live(open, concat(base, "--drop-cut", "3")).exit(), "--drop-cut without a control");
        assertEquals(2, live(open, concat(base, "--negative-control", "drop-cut-both", "--drop-cut", "100000")).exit(), "a cut the reference does not list");
        assertEquals(2, live(open, concat(base, "--shard", "inj-baseline")).exit());
        assertEquals(2, live(open, "--live-recording", tmp.resolve("nothing").toString(), "--out", tmp.resolve("out").toString()).exit());
    }

    static String[] concat(String[] a, String... b) {
        String[] r = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        return r;
    }
}
