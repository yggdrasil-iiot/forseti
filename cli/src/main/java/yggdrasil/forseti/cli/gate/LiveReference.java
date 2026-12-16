package yggdrasil.forseti.cli.gate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;
import yggdrasil.forseti.cli.live.CaptureLock;
import yggdrasil.forseti.cli.recording.CaptureTruth;
import yggdrasil.forseti.cli.recording.Recording;
import yggdrasil.forseti.cli.recording.ReplayRecording;
import yggdrasil.forseti.cli.recording.RoutingManifest;
import yggdrasil.forseti.cli.replay.ReplayInput;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.InputParser;

/** The pre-registered reference of a live replay (work item F1, test F1-06): what an engine replay of one captured recording must
 *  show, written before any engine runs and derived from the capture and the registry only, never from a run's output, so that neither
 *  the engine's committed journal nor the oracle's output can move it. Its SHA-256 is recorded beside it and checked again before the
 *  comparison ({@link LiveReplay}).
 *
 *  <p>{@code <capture>} is a committed live recording ({@code fixtures/live-recordings/<name>}) or a live-loop run directory: its
 *  {@code recording/} (step-3 format) and, when present, its {@code recording.capture-lock.json}, which the capture must match
 *  ({@link CaptureLock}). The reference holds:
 *  <ul><li>{@code original}: the manifest's raw SHA-256, every file's raw SHA-256 (checked against the manifest's digests), the capture
 *  lock's raw SHA-256, and their digest;</li>
 *  <li>{@code converted}: the replay input, every subscribed partition's records converted as the batch writer sends them
 *  ({@link ReplayInput}: key, headers, value bytes; no timestamp), each partition's record count and SHA-256 over its records in order,
 *  each framed with its recording offset, and the digest over every partition;</li>
 *  <li>{@code correspondence}: per partition, the segments {@code [recordingFrom, convertedFrom, length]} that map recording offsets to
 *  the converted records (the conversion keeps every record and its order, so one segment per non-empty partition);</li>
 *  <li>{@code subscribed}: the partitions the replay writes per input topic (the routing manifest's; none of {@code mfg.occupancy} under
 *  a plc-stamped rule with crossCheck none, which no job reads);</li>
 *  <li>{@code mapping}: the rule pin of the manifest, the routing digest, and the raw SHA-256 of the stream's head file and of the pinned
 *  release's {@code release.json} in the registry;</li>
 *  <li>{@code cutIds} and {@code cuts}: every cut of the batch manifest in order, with each subscribed partition's inclusive
 *  through-offset ({@code -1}: nothing yet) and the number of records the cut delivers there;</li>
 *  <li>{@code categories}: the records counted as {@code correction} (an occupancy event with an {@code errorDeclaration}),
 *  {@code late} (a process message whose recorded broker timestamp lies more than the rule's {@code outOfOrdernessMs} after its largest
 *  valid member {@code sourceTs}) and {@code normal} (every other record). They describe the input; none of them is a pass criterion.</li></ul>
 *  The document carries no path and no time, so the same capture and registry give the same bytes. */
public final class LiveReference {
    private LiveReference() {}

    public static final String FILE = "reference.json", SHA_FILE = "reference.sha256", KIND = "forseti-live-replay-reference";
    public static final int VERSION = 1;
    public static final String CONVERSION = "replay-input-1";

    /** The capture directory's recording ({@code <capture>/recording}). */
    public static Path recordingOf(Path capture) { return capture.resolve("recording"); }

    /** The capture lock beside the recording ({@code <capture>/recording.capture-lock.json}), whether or not it exists. */
    public static Path lockOf(Path capture) { return capture.resolve("recording.capture-lock.json"); }

    /** The reference of {@code capture} on {@code registry}; refuses (an {@link IllegalArgumentException}) a capture whose files do not
     *  match its manifest's digests, whose batches leave a record out, or which does not match its capture lock. */
    public static ObjectNode derive(Path capture, Path registry) {
        Path dir = recordingOf(capture);
        if (!Files.isDirectory(dir)) throw new IllegalArgumentException(capture + ": no recording/ directory");
        Recording rec = Recording.open(dir);
        rec.verifyDigests();
        rec.verifyBatches();
        JsonNode manifest = rec.manifest(), pin = manifest.get("rule");
        if (pin == null) throw new IllegalArgumentException(capture + ": the manifest has no rule");
        Path lock = lockOf(capture);
        String lockSha = null;
        try {
            if (Files.isRegularFile(lock)) {
                List<String> problems = new ArrayList<>(CaptureLock.check(dir, registry));
                if (problems.isEmpty()) problems.addAll(CaptureLock.compare(CaptureLock.lock(dir), Files.readAllBytes(lock)));
                if (!problems.isEmpty()) throw new IllegalArgumentException(capture + ": the capture does not match its capture lock: " + problems);
                lockSha = Canonical.digestOf(Files.readAllBytes(lock));
            }
        } catch (IOException e) { throw new UncheckedIOException(e); }

        ObjectNode r = Json.object().put("kind", KIND).put("referenceVersion", VERSION).put("recording", capture.toAbsolutePath().normalize().getFileName().toString())
            .put("manifestName", manifest.path("name").asText(null));
        r.put("synthetic", manifest.path("synthetic").asBoolean(false));

        // the original
        ObjectNode original = r.putObject("original");
        String manifestSha = sha(dir.resolve(Recording.MANIFEST));
        original.put("manifestSha256", manifestSha);
        ObjectNode files = original.putObject("files");
        new TreeMap<>(rec.digests()).forEach(files::put);
        original.put("captureLockSha256", lockSha);
        original.put("sha256", Canonical.digest(Json.object().put("manifestSha256", manifestSha).<ObjectNode>set("files", files.deepCopy()).put("captureLockSha256", lockSha)));

        // the mapping and the subscription the replay writes
        CaptureTruth.Temporal temporal = CaptureTruth.temporal(registry, pin);
        RoutingManifest routing = rec.routing();
        ObjectNode mapping = r.putObject("mapping");
        for (String f : List.of("stream", "releaseId", "version", "attributionRuleId", "attributionRuleVersion")) mapping.put(f, Json.text(pin, f));
        mapping.put("mode", temporal.mode()).put("crossCheck", temporal.crossCheck()).put("routingDigest", routing.routingDigest());
        Path m = registry.resolve("mappings");
        mapping.put("headSha256", sha(m.resolve("heads").resolve(Json.text(pin, "stream") + ".json")));
        mapping.put("releaseSha256", sha(m.resolve("releases").resolve(Json.text(pin, "releaseId")).resolve(Json.text(pin, "version")).resolve("release.json")));
        Map<String, List<Integer>> subscribed = subscribed(routing, temporal);
        ObjectNode sub = r.putObject("subscribed");
        subscribed.forEach((t, ps) -> { ArrayNode a = sub.putArray(t); ps.forEach(a::add); });

        // the converted input, its correspondence and the categories, partition by partition
        ObjectNode converted = r.putObject("converted").put("conversion", CONVERSION);
        ObjectNode parts = converted.putObject("partitions"), corr = r.putObject("correspondence");
        long normal = 0, late = 0, correction = 0;
        MessageDigest all = sha256();
        for (Map.Entry<String, List<Integer>> e : subscribed.entrySet())
            for (int p : e.getValue()) {
                String t = e.getKey(), name = t + "/" + p;
                MessageDigest md = sha256();
                long n = 0;
                try (Recording.Reader reader = rec.reader(t, p)) {
                    for (Recording.Line l; (l = reader.next()) != null; n++) {
                        md.update(ByteBuffer.allocate(8).putLong(l.record().offset()).array());
                        ReplayInput.of(l).digestInto(md);
                        String c = category(t, p, l, routing, manifest.path("definitions"), temporal.outOfOrdernessMs());
                        if (c.equals("late")) late++; else if (c.equals("correction")) correction++; else normal++;
                    }
                }
                String digest = HexFormat.of().formatHex(md.digest());
                ObjectNode x = parts.putObject(name);
                Json.putSafe(x, "records", n);
                x.put("sha256", digest);
                ArrayNode segs = corr.putArray(name);
                if (n > 0) segs.addArray().add(0).add(0).add(n);
                all.update((name + "\n" + n + "\n" + digest + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
        converted.put("sha256", HexFormat.of().formatHex(all.digest()));

        // the cuts, their per-partition boundaries and counts
        ArrayNode ids = r.putArray("cutIds"), cuts = r.putArray("cuts");
        Map<String, Long> previous = new HashMap<>();
        for (Recording.Batch b : rec.batches()) {
            ids.add(b.cutId());
            ObjectNode c = Json.putSafe(Json.object(), "cutId", b.cutId());
            ObjectNode ps = c.putObject("partitions");
            for (Map.Entry<String, List<Integer>> e : subscribed.entrySet())
                for (int p : e.getValue()) {
                    String name = e.getKey() + "/" + p;
                    long through = b.through(e.getKey(), p), before = previous.getOrDefault(name, -1L);
                    ObjectNode x = ps.putObject(name);
                    Json.putSafe(x, "through", through);
                    Json.putSafe(x, "count", through - before);
                    previous.put(name, through);
                }
            cuts.add(c);
        }

        ObjectNode cat = r.putObject("categories");
        Json.putSafe(cat, "normal", normal);
        Json.putSafe(cat, "late", late);
        Json.putSafe(cat, "correction", correction);
        Json.putSafe(cat, "lateAfterMs", temporal.outOfOrdernessMs());
        cat.put("definition", "correction: an occupancy event with an errorDeclaration; late: a process message whose recorded broker timestamp lies more than"
            + " lateAfterMs (the rule's outOfOrdernessMs) after its largest valid member sourceTs; normal: every other record of a subscribed partition");
        return r;
    }

    /** The partitions the replay writes per input topic, in input-topic order. */
    static Map<String, List<Integer>> subscribed(RoutingManifest routing, CaptureTruth.Temporal temporal) {
        boolean occupancyRead = !("plc-stamped".equals(temporal.mode()) && "none".equals(temporal.crossCheck()));
        Map<String, List<Integer>> m = new LinkedHashMap<>();
        for (String t : RoutingManifest.TOPICS) m.put(t, t.equals(InputParser.OCCUPANCY) && !occupancyRead ? List.of() : routing.subscribed(t));
        return m;
    }

    static String category(String topic, int partition, Recording.Line l, RoutingManifest routing, JsonNode definitions, long lateAfterMs) {
        if (topic.equals(InputParser.OCCUPANCY)) {
            JsonNode v = l.record().value();
            return v.isObject() && v.has("errorDeclaration") && !v.get("errorDeclaration").isNull() ? "correction" : "normal";
        }
        if (topic.equals(InputParser.MESSAGES) && l.record().timestamp() != null) {
            ReplayRecording.Timing t = ReplayRecording.timing(topic, partition, l.record().offset(), l.record().key(), Recording.valueBytes(l.bytes()), routing, definitions);
            if (t.maxTs() != null && l.record().timestamp() - t.maxTs() > lateAfterMs) return "late";
        }
        return "normal";
    }

    /** The bytes of a reference as written ({@link Json#pretty}). */
    public static byte[] bytes(ObjectNode reference) { return Json.pretty(reference); }

    /** Writes {@code reference} to {@code file} and its raw SHA-256 to {@code file}'s sibling {@link #SHA_FILE}; returns the SHA-256. */
    public static String write(Path file, ObjectNode reference) {
        byte[] b = bytes(reference);
        String sha = Canonical.digestOf(b);
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
            Files.write(file, b);
            Files.writeString(file.resolveSibling(SHA_FILE), sha + "\n");
        } catch (IOException e) { throw new UncheckedIOException(e); }
        return sha;
    }

    /** The reference in {@code file}, checked: its raw SHA-256 is {@code sha256} and it is a reference of this version. */
    public static JsonNode read(Path file, String sha256) {
        byte[] b;
        try { b = Files.readAllBytes(file); } catch (IOException e) { throw new IllegalArgumentException("no reference " + file); }
        String actual = Canonical.digestOf(b);
        if (!actual.equals(sha256)) throw new IllegalArgumentException("the reference " + file.getFileName() + " has the SHA-256 " + actual + ", " + sha256 + " was recorded");
        JsonNode n = Json.read(b);
        if (!KIND.equals(n.path("kind").asText()) || n.path("referenceVersion").asInt() != VERSION) throw new IllegalArgumentException(file + " is not a live replay reference of version " + VERSION);
        return n;
    }

    static String sha(Path f) {
        try { return Canonical.digestOf(Files.readAllBytes(f)); } catch (IOException e) { throw new IllegalArgumentException("cannot read " + f.getFileName() + ": " + e.getMessage()); }
    }

    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); } catch (java.security.NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}
