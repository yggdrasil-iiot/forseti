package yggdrasil.forseti.cli.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import yggdrasil.forseti.cli.replay.ReplayTopics;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.generation.Generation;
import yggdrasil.forseti.core.journal.Pins;

/** The OpenLineage events of one run ({@code forseti run --lineage <file>}, and every run of an engine on Kafka), one JSON event per
 *  appended line: {@code START} once the run ID and the pins are fixed, then {@code COMPLETE} after {@code run.json}, or {@code FAIL}. A
 *  run refused before it has an ID emits nothing. The event's run ID is the {@code pins.job.runId} every journal row carries, which is
 *  how a row leads to its event.
 *  <ul><li>Inputs: for the core harness the Kafka topics the recording was captured from (the operator names the broker and the topic
 *  prefix; a recording does not know them), for an engine on Kafka the topics it read; with the consumed half-open offset ranges, each
 *  governed definition as {@code recipe/<templateRef>} and the mapping release, both with their version and SHA-256 in the standard
 *  version facet.</li>
 *  <li>Outputs: the journals. The core harness writes them to files, so their namespace is {@code forseti://<scope>}; an engine on Kafka
 *  writes topics, which are named as such. Only {@code COMPLETE} names them, with the SHA-256 of each file (an engine's: of the dump of
 *  the topic) and the data contract they keep ({@link JournalContract}).</li></ul>
 *  Wall-clock times appear here only; {@code run.json} stays free of them. */
public class Lineage {
    static final String PRODUCER = "https://github.com/yggdrasil-iiot/forseti";
    static final String FACETS = "https://raw.githubusercontent.com/yggdrasil-iiot/forseti/main/schemas/lineage-facets-1.1.0.schema.json#/$defs/";
    private static final String SPEC = "https://openlineage.io/spec/";
    private static final Pattern KAFKA = Pattern.compile("kafka://[A-Za-z0-9.-]+:[0-9]{1,5}");

    private final Path file;
    private final String kafka, prefix;
    private final Clock clock;
    private final boolean topics;                // the journals are topics of the same broker and prefix
    private String runId, scope;                 // null until start
    private boolean started;                     // START is written
    private ObjectNode job, pinsFacet;
    private ArrayNode inputs;

    /** @param kafka the OpenLineage namespace of the input topics, {@code kafka://<host>:<port>}
     *  @param prefix the prefix the captured topics carried, or null */
    public Lineage(Path file, String kafka, String prefix, Clock clock) { this(file, kafka, prefix, clock, false); }

    /** The events of an engine run whose inputs and journals are topics of the broker {@code bootstrap}, named {@code prefix + topic}. */
    public static Lineage onKafka(Path file, String bootstrap, String prefix, Clock clock) { return new Lineage(file, "kafka://" + bootstrap, prefix, clock, true); }

    private Lineage(Path file, String kafka, String prefix, Clock clock, boolean topics) {
        if (!KAFKA.matcher(kafka).matches()) throw new IllegalArgumentException("lineage broker " + kafka + ": kafka://<host>:<port>");
        this.file = file; this.kafka = kafka; this.prefix = prefix == null ? "" : prefix; this.clock = clock; this.topics = topics;
    }

    public void start(Generation g, String registeredRowSha256, String scope, Pins pins, Map<String, List<Integer>> subscribed) {
        this.scope = scope;
        runId = pins.job().runId();
        job = Json.object().put("namespace", "forseti").put("name", pins.job().engine() + "." + scope);
        job.putObject("facets");
        JsonNode head = g.releaseEvidence().path("head");
        pinsFacet = facet("Pins");
        Json.putSafe(pinsFacet, "generation", g.generation()).put("registeredRowSha256", registeredRowSha256).put("rulesDigest", g.rulesDigest());
        ObjectNode h = pinsFacet.putObject("head");
        for (String k : List.of("stream", "headVersion", "headSha256", "attestationSha256", "statementSha256", "releaseId", "version", "releaseSha256")) h.set(k, head.path(k));
        pinsFacet.setAll(pins.toJson());

        inputs = Json.JSON.createArrayNode();
        subscribed.forEach((topic, partitions) -> { if (!partitions.isEmpty()) dataset(inputs, kafka, prefix + topic); });
        String governed = "bifrost://" + pins.hierarchy().path("id").textValue();
        // devices may run different versions of one template: every distinct one is an entry; which device had which is in the pins facet
        for (Pins.Definition d : new LinkedHashSet<>(pins.definitions().values()))
            version(dataset(inputs, governed, "recipe/" + d.templateRef()), d.version() + "@sha256:" + d.sha256());
        version(dataset(inputs, governed, "mapping/" + head.path("releaseId").textValue()), head.path("version").textValue() + "@sha256:" + head.path("releaseSha256").textValue());
        emit("START", pinsFacet, inputs, Json.JSON.createArrayNode(), null);
        started = true;
    }

    /** @param out the run directory: {@code journals/<topic>/} and {@code quarantine/}
     *  @param ranges per input topic and partition, the offsets of the records the run judged, as offsets of the topics the events name */
    public void complete(Path out, String recordingManifestSha256, Map<String, Map<Integer, CutLog.Range>> ranges) {
        ObjectNode pins = pinsFacet.deepCopy().put("recordingManifestSha256", recordingManifestSha256);   // on COMPLETE only, also when this fails
        ArrayNode in = inputs.deepCopy();
        for (JsonNode d : in) {
            if (!d.path("namespace").textValue().equals(kafka)) continue;
            ObjectNode offsets = facet("Offsets");
            JsonNode read = CutLog.ranges(ranges).get(d.path("name").textValue().substring(prefix.length()));
            offsets.set("ranges", read == null ? Json.object() : read);
            ((ObjectNode) d).putObject("inputFacets").set("forseti_offsets", offsets);
        }
        ArrayNode outputs = Json.JSON.createArrayNode();
        Path journals = out.resolve("journals");
        // an engine's topics exist whether or not a record was written to them; the dump makes no file of an empty partition
        if (topics) for (String topic : ReplayTopics.OUTPUTS) output(outputs, topic, topic.equals(ReplayTopics.QUARANTINE) ? out.resolve("quarantine") : journals.resolve(topic));
        else {
            for (String topic : names(journals)) output(outputs, topic, journals.resolve(topic));
            if (Files.isDirectory(out.resolve("quarantine"))) output(outputs, ReplayTopics.QUARANTINE, out.resolve("quarantine"));
        }
        emit("COMPLETE", pins, in, outputs, null);
    }

    private void output(ArrayNode outputs, String topic, Path dir) {
        ObjectNode d = topics ? dataset(outputs, kafka, prefix + topic) : dataset(outputs, "forseti://" + scope, topic);
        version(d, runId);
        ObjectNode files = Json.object(), journal = facet("Journal"), facets = d.putObject("outputFacets");
        if (Files.isDirectory(dir)) for (String f : names(dir)) files.put(f, sha256(dir.resolve(f)));
        journal.set("files", files);
        facets.set("forseti_journal", journal);
        JournalContract c = JournalContract.builtIn();
        if (!c.describes(topic)) throw new IllegalStateException("the contract " + c.id() + " " + c.version() + " does not describe " + topic);
        facets.set("forseti_contract", facet("Contract").put("id", c.id()).put("version", c.version()).put("sha256", c.sha256()).put("topic", topic));
    }

    /** Closes a run whose START is written as failed; nothing for any other. */
    public void fail(Throwable cause) {
        if (!started) return;
        ObjectNode error = Json.object().put("_producer", PRODUCER).put("_schemaURL", SPEC + "facets/1-0-1/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet")
            .put("message", String.valueOf(cause)).put("programmingLanguage", "java");
        emit("FAIL", pinsFacet, inputs, Json.JSON.createArrayNode(), error);
    }

    private void emit(String type, ObjectNode pins, ArrayNode in, ArrayNode out, ObjectNode error) {
        ObjectNode e = Json.object().put("eventType", type).put("eventTime", clock.instant().truncatedTo(ChronoUnit.MILLIS).toString())
            .put("producer", PRODUCER).put("schemaURL", SPEC + "2-0-2/OpenLineage.json#/$defs/RunEvent");
        ObjectNode facets = e.putObject("run").put("runId", runId).putObject("facets");
        facets.set("forseti_pins", pins);
        if (error != null) facets.set("errorMessage", error);
        e.set("job", job);
        e.set("inputs", in);
        e.set("outputs", out);
        try {
            if (file.toAbsolutePath().getParent() != null) Files.createDirectories(file.toAbsolutePath().getParent());
            Files.writeString(file, Canonical.utf8(Canonical.bytes(e)) + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException x) { throw new UncheckedIOException(x); }
    }

    private static ObjectNode facet(String def) { return Json.object().put("_producer", PRODUCER).put("_schemaURL", FACETS + def); }

    private static ObjectNode dataset(ArrayNode to, String namespace, String name) {
        ObjectNode d = to.addObject().put("namespace", namespace).put("name", name);
        d.putObject("facets");
        return d;
    }

    private static void version(ObjectNode dataset, String version) {
        ((ObjectNode) dataset.get("facets")).putObject("version").put("_producer", PRODUCER)
            .put("_schemaURL", SPEC + "facets/1-0-1/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet").put("datasetVersion", version);
    }

    private static TreeSet<String> names(Path dir) {
        TreeSet<String> l = new TreeSet<>();
        try (Stream<Path> s = Files.list(dir)) { s.forEach(p -> l.add(p.getFileName().toString())); }
        catch (IOException e) { throw new UncheckedIOException(e); }
        return l;
    }

    /** SHA-256 of a file's bytes, read as a stream: a journal of a long recording is larger than an array can be. */
    public static String sha256(Path f) {
        try (InputStream in = Files.newInputStream(f)) {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[1 << 16];
            for (int n; (n = in.read(buffer)) > 0;) md.update(buffer, 0, n);
            return HexFormat.of().formatHex(md.digest());
        } catch (IOException e) { throw new UncheckedIOException(e); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}
