package yggdrasil.forseti.cli.gate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Function;
import yggdrasil.forseti.cli.replay.ReplayEngine;
import yggdrasil.forseti.core.Json;

/**
 * The live replay of work item F1, test F1-06: one captured recording (a committed live recording or a live-loop run directory) run on
 * a replay engine through the engine-neutral replay path ({@link ReplayGate#runLive}: the same registration, run, oracle comparison at
 * every cut, integrity checks and per-run replay findings as a gate run), checked against a reference pre-registered before the engine
 * starts ({@link LiveReference}).
 *
 * <p>Order of a run: the capture is checked (its digests, batches and capture lock) and the reference derived from it and the registry
 * alone and written to {@code <out>/reference.json}, its SHA-256 to {@code <out>/reference.sha256} and printed (or, with
 * {@code --reference <file> --reference-sha256 <hex>}, a reference registered earlier is checked against its recorded SHA-256 and against
 * the capture: derived again, it must be the same bytes); then the engine runs; then the reference is read again and must still have
 * its SHA-256; then the engine's actual cut list (its committed output journal) and the oracle's actual cut list (its run record) are
 * checked against it ({@link LiveCuts}), and the comparison of the engine's journals with the oracle at every cut is reported per
 * category. The reference is never written from a run's output.
 *
 * <p>The replay passes when: the reference's list = the engine's = the oracle's, with every cut's per-partition boundary and record count
 * the reference's; the number of cuts compared equals the reference's and is above 0, and rows were compared; zero differences in
 * duplicates (both disposition ledgers, and consecutive equal revisions), attribution ({@code forseti.samples}), the impact set
 * ({@code forseti.affected}, {@code forseti.affected-sets}), deletions (keys one side has and the other lacks, and delete revisions out
 * of sequence) and corrections ({@code forseti.work-records}), and in the oracle's stream; the integrity checks clean and every input
 * disposed; every per-run replay finding empty; the run not crashed. The ground truth of the capture ({@code expected.json}) is
 * reported, not required: its brackets are those of the per-station W1 form of the capture's harness, and an engine may report another
 * ({@link ReplayEngine#w1Form}).
 *
 * <p>{@code --negative-control drop-cut-<engine>|drop-cut-oracle|drop-cut-both [--drop-cut <id>]} removes one cut (default the
 * reference's middle cut) from the engine's actual list, the oracle's, or both, after they are read; the run must then fail (exit 1)
 * with that cut reported missing from exactly those sides, and nothing else wrong: the report's {@code control.held}
 * ({@code scripts/check-control-report.py} with the layout {@code live}).
 *
 * <p>Exit 0 when the replay passes (a control run: never), 1 otherwise, 2 for a usage error. The report
 * ({@code <out>/live-replay-report.json}, also printed) carries no path.
 */
public final class LiveReplay {
    private LiveReplay() {}

    public static final String REPORT = "live-replay-report.json", KIND = "forseti-live-replay";
    public static final Set<String> FLAGS = Set.of("live-recording", "reference", "reference-sha256", "drop-cut");

    /** Whether {@code flags} ask for a live replay. */
    public static boolean asked(Map<String, String> flags) { return flags.containsKey("live-recording"); }

    /** {@code flags}: the engine's parsed command line, with {@code live-recording}, {@code out}, {@code python}, {@code registry},
     *  {@code trusted-keys}, {@code reference}, {@code reference-sha256}, {@code negative-control}, {@code drop-cut} and the engine's
     *  own; {@code open}: makes the engine, called only once the reference is registered. */
    public static int main(String engine, Map<String, String> flags, String command, Function<Map<String, String>, ReplayEngine> open, PrintStream out, PrintStream err) {
        Path root = Path.of("").toAbsolutePath();
        Path capture, registry = root.resolve(flags.getOrDefault("registry", "fixtures/live/registry"));
        Path outDir = Path.of(flags.getOrDefault("out", "build/" + engine + "-live")).toAbsolutePath();
        String control = flags.get("negative-control");
        List<String> sides = List.of();
        ObjectNode reference;
        String referenceSha;
        Long drop = null;
        try {
            for (String f : List.of("shard", "aggregate", "registry-next"))
                if (flags.containsKey(f)) throw new IllegalArgumentException("--" + f + " does not apply to --live-recording");
            capture = root.resolve(flags.get("live-recording")).normalize();
            if (!Files.isDirectory(LiveReference.recordingOf(capture))) throw new IllegalArgumentException("--live-recording " + flags.get("live-recording") + ": no recording/ directory");
            if (control != null) sides = LiveCuts.sidesOf(control, engine);
            else if (flags.containsKey("drop-cut")) throw new IllegalArgumentException("--drop-cut needs --negative-control");
            if (flags.containsKey("reference") != flags.containsKey("reference-sha256")) throw new IllegalArgumentException("--reference and --reference-sha256 go together");
            // the reference: derived from the capture and the registry before anything runs, or one registered earlier, checked
            ObjectNode derived = LiveReference.derive(capture, registry);
            Files.createDirectories(outDir);
            if (flags.containsKey("reference")) {
                Path given = root.resolve(flags.get("reference"));
                JsonNode r = LiveReference.read(given, flags.get("reference-sha256"));
                if (!Arrays.equals(LiveReference.bytes(derived), Files.readAllBytes(given)))
                    throw new IllegalArgumentException("--reference " + flags.get("reference") + " is not the reference of " + flags.get("live-recording") + " on this registry");
                reference = (ObjectNode) r;
                referenceSha = flags.get("reference-sha256");
                if (!given.toAbsolutePath().normalize().equals(outDir.resolve(LiveReference.FILE).normalize())) LiveReference.write(outDir.resolve(LiveReference.FILE), reference);
            } else {
                reference = derived;
                referenceSha = LiveReference.write(outDir.resolve(LiveReference.FILE), reference);
            }
            if (control != null) {
                LiveCuts.Side ref = LiveCuts.reference(reference);
                drop = flags.containsKey("drop-cut") ? Long.valueOf(Long.parseLong(flags.get("drop-cut"))) : Long.valueOf(LiveCuts.defaultDrop(ref));
                if (!ref.cutIds().contains(drop)) throw new IllegalArgumentException("--drop-cut " + drop + ": not a cut of the reference");
            }
        } catch (RuntimeException | java.io.IOException e) {
            err.println(e.getMessage());
            err.println("usage: forseti gate --engine " + engine + " --live-recording <dir> [--out <dir>] [--python <interpreter>] [--registry <dir>]"
                + " [--reference <file> --reference-sha256 <hex>] [--negative-control " + String.join("|", LiveCuts.controls(engine)) + " [--drop-cut <id>]]");
            return 2;
        }
        out.println("reference " + referenceSha + " (" + LiveReference.FILE + ", " + reference.path("cutIds").size() + " cuts), registered before the run");

        String label = "live-" + reference.path("recording").asText();
        ReplayGate.LiveMade made = null;
        String crash = null;
        try {
            made = ReplayGate.runLive(engine, flags, command, label, LiveReference.recordingOf(capture), Json.object(), open, outDir, out, err);
            if (made.run().failure != null) crash = made.run().failure;
        } catch (Exception | Error x) {
            crash = "crashed: " + x;
            x.printStackTrace(err);
        }
        ObjectNode report = report(engine, reference, referenceSha, outDir, capture, registry, made, crash, control, sides, drop);
        byte[] bytes = Json.pretty(report);
        try { Files.write(outDir.resolve(REPORT), bytes); } catch (java.io.IOException e) { err.println("cannot write the report: " + e); return 1; }
        out.print(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
        out.println((report.path("passed").asBoolean() ? "PASSED" : "FAILED") + " " + label + (control == null ? "" : ", control " + control + (report.path("control").path("held").asBoolean() ? " held" : " NOT held")));
        return report.path("passed").asBoolean() ? 0 : 1;
    }

    /** The report of a live replay; {@code made} null or {@code crash} set when the run did not finish. */
    static ObjectNode report(String engine, ObjectNode reference, String referenceSha, Path outDir, Path capture, Path registry, ReplayGate.LiveMade made, String crash,
                             String control, List<String> sides, Long drop) {
        ObjectNode r = Json.object().put("kind", KIND).put("liveReplayVersion", 1).put("engine", engine).put("recording", reference.path("recording").asText());
        Map<String, Boolean> criteria = new LinkedHashMap<>();

        // the reference: its SHA-256 as recorded before the run, unchanged after it, and still the capture's
        ObjectNode ref = r.putObject("reference");
        ref.put("file", LiveReference.FILE).put("sha256", referenceSha);
        List<String> refProblems = new ArrayList<>();
        try { LiveReference.read(outDir.resolve(LiveReference.FILE), referenceSha); } catch (RuntimeException e) { refProblems.add("after the run: " + e.getMessage()); }
        try {
            if (!Arrays.equals(LiveReference.bytes(LiveReference.derive(capture, registry)), LiveReference.bytes(reference))) refProblems.add("after the run the capture derives another reference");
        } catch (RuntimeException e) { refProblems.add("after the run the capture derives no reference: " + e.getMessage()); }
        ArrayNode rp = ref.putArray("problems");
        refProblems.forEach(rp::add);
        ref.set("original", reference.path("original").deepCopy());
        ref.put("convertedSha256", reference.path("converted").path("sha256").asText());
        ref.set("mapping", reference.path("mapping").deepCopy());
        ref.set("subscribed", reference.path("subscribed").deepCopy());
        ref.set("categories", reference.path("categories").deepCopy());
        criteria.put("reference-unchanged", refProblems.isEmpty());

        Scenarios.Run run = made == null ? null : made.run();
        boolean finished = crash == null && run != null && run.tally != null && run.fold != null;
        r.put("crash", crash);
        criteria.put("run-finished", finished);

        // the cut lists
        LiveCuts.Side refSide = LiveCuts.reference(reference);
        LiveCuts.Side eng, ora;
        try {
            eng = finished && run.journals != null ? LiveCuts.engine(engine, run.journals) : new LiveCuts.Side(engine, List.of(), Map.of(), Map.of(), List.of("no committed journal: the run did not finish"));
        } catch (java.io.IOException e) { eng = new LiveCuts.Side(engine, List.of(), Map.of(), Map.of(), List.of("the committed journal is unreadable: " + e)); }
        JsonNode oracleRun = null;
        if (finished && Files.isRegularFile(made.work().resolve(ReplayGate.ORACLE_RECORD))) oracleRun = Json.read(made.work().resolve(ReplayGate.ORACLE_RECORD));
        ora = LiveCuts.oracle(oracleRun, finished ? run.tally.comparedIds : List.of());
        if (drop != null) {
            if (sides.contains(engine)) eng = LiveCuts.drop(eng, drop);
            if (sides.contains(LiveCuts.ORACLE)) ora = LiveCuts.drop(ora, drop);
        }
        ObjectNode check = LiveCuts.check(refSide, eng, ora);
        r.set("cuts", check);
        criteria.put("cut-lists-and-boundaries", LiveCuts.holds(check));

        // the comparison with the oracle at every cut, per category
        ObjectNode content = r.putObject("comparison");
        boolean compared = false, contentClean = false, integrity = false, findingsClean = false;
        if (finished) {
            Comparison.Tally t = run.tally;
            Json.putSafe(content, "cutsCompared", t.cuts);
            Json.putSafe(content, "rowsCompared", t.rowsCompared);
            Json.putSafe(content, "dispositionsCompared", t.dispositionsCompared);
            Json.putSafe(content, "differences", t.differences);
            Json.putSafe(content, "oracleDigestMismatches", t.oracleDigestMismatches);
            ObjectNode cats = content.putObject("differencesByCategory");
            long dup = by(t, RunFold.LEDGER1) + by(t, RunFold.LEDGER2) + run.fold.findings.count("J-NO-EQUAL-CONSECUTIVE");
            long attribution = by(t, RunFold.SAMPLES);
            long impact = by(t, RunFold.AFFECTED) + by(t, RunFold.SETS);
            long deletions = t.presenceDifferences.values().stream().mapToLong(Long::longValue).sum() + run.fold.findings.count("J-REVISION-CONTINUITY");
            long corrections = by(t, RunFold.WR);
            long stream = by(t, Comparison.STREAM_TOPIC) + by(t, "oracle-diagnostic") + t.oracleDigestMismatches;
            Json.putSafe(cats, "duplicates", dup);
            Json.putSafe(cats, "attribution", attribution);
            Json.putSafe(cats, "impactSet", impact);
            Json.putSafe(cats, "deletions", deletions);
            Json.putSafe(cats, "corrections", corrections);
            Json.putSafe(cats, "oracleStream", stream);
            ObjectNode bt = content.putObject("differencesByTopic");
            t.differencesByTopic.forEach((k, v) -> Json.putSafe(bt, k, v));
            ObjectNode pr = content.putObject("presenceDifferences");
            t.presenceDifferences.forEach((k, v) -> Json.putSafe(pr, k, v));
            ArrayNode ex = content.putArray("differenceExamples");
            t.examples.forEach(ex::add);
            content.put("categoryDefinition", "duplicates: both disposition ledgers and J-NO-EQUAL-CONSECUTIVE; attribution: forseti.samples; impactSet: forseti.affected"
                + " and forseti.affected-sets; deletions: keys on one side only and J-REVISION-CONTINUITY; corrections: forseti.work-records; oracleStream: the oracle's"
                + " stream, its diagnostic rerun and digest mismatches");
            compared = t.cuts > 0 && t.rowsCompared > 0 && t.cuts == refSide.cutIds().size();
            contentClean = t.differences == 0 && dup + attribution + impact + deletions + corrections + stream == 0;

            ObjectNode in = r.putObject("integrity");
            in.put("clean", run.fold.findings.clean());
            ObjectNode fi = in.putObject("findings");
            for (String c : run.fold.findings.checks()) Json.putSafe(fi.putObject(c), "count", run.fold.findings.count(c)).put("examples", run.fold.findings.describe(c));
            if (run.measures != null) {
                Json.putSafe(in, "deliveries", run.measures.deliveries());
                Json.putSafe(in, "inputsWithoutDisposition", run.measures.inputsWithoutDisposition());
                Json.putSafe(in, "acceptedLateSamples", run.measures.acceptedLateSamples());
                Json.putSafe(in, "longestAcceptedLatenessMs", run.measures.longestLatenessMs());
            }
            integrity = run.fold.findings.clean() && run.measures != null && run.measures.inputsWithoutDisposition() == 0;

            ObjectNode rf = r.putObject("replayFindings");
            findingsClean = run.replay != null;
            if (run.replay != null) {
                rf.setAll(run.replay.deepCopy());
                for (JsonNode x : run.replay) if (x.path("count").asLong() != 0) findingsClean = false;
            }

            ObjectNode gt = r.putObject("groundTruth");
            gt.put("required", false).put("w1Form", run.cutLog == null ? null : run.cutLog.path("w1Form").asText(null));
            if (run.outcome != null) {
                gt.put("ok", run.outcome.ok());
                gt.put("describe", run.outcome.describe());
            }
            gt.put("why", "the capture's expected brackets are those of the per-station W1 form; a min-over-partitions engine may settle a visit at another cut");
            ObjectNode rr = r.putObject("run");
            rr.put("label", run.label());
            rr.put("rulesDigest", run.rulesDigest);
            if (run.generation != null) Json.putSafe(rr, "generation", run.generation.generation());
            if (run.runJson != null) rr.put("runId", run.runJson.path("runId").asText(null));
            rr.set("engineSummary", made.engineSummary());
        }
        criteria.put("compared", compared);
        criteria.put("content-equal", contentClean);
        criteria.put("integrity", integrity);
        criteria.put("replay-findings", findingsClean);

        ObjectNode cr = r.putObject("criteria");
        criteria.forEach(cr::put);
        boolean passed = !criteria.containsValue(false);
        if (control != null) {
            ObjectNode c = r.putObject("control").put("name", control);
            ArrayNode s = c.putArray("sides");
            sides.forEach(s::add);
            Json.putSafe(c, "droppedCutId", drop);
            List<String> problems = new ArrayList<>(LiveCuts.controlProblems(check, refSide, drop, sides));
            criteria.forEach((k, v) -> { if (!k.equals("cut-lists-and-boundaries") && !v) problems.add("the criterion " + k + " failed, which the control does not touch"); });
            ArrayNode p = c.putArray("problems");
            problems.forEach(p::add);
            c.put("held", problems.isEmpty());
            passed = false;   // a control run never passes
        }
        r.put("passed", passed);
        return r;
    }

    private static long by(Comparison.Tally t, String topic) { return t.differencesByTopic.getOrDefault(topic, 0L); }
}
