package yggdrasil.forseti.cli.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.generation.Generation;
import yggdrasil.forseti.core.journal.Pins;

/** The OpenLineage events of one run ({@code forseti run --lineage <file>}), one JSON event per appended line: {@code START} once the
 *  run ID and the pins are fixed, then {@code COMPLETE} after {@code run.json}, or {@code FAIL}. A run refused before it has an ID emits
 *  nothing. The event's run ID is the {@code pins.job.runId} every journal row carries, which is how a row leads to its event.
 *  <ul><li>Inputs: the Kafka topics the recording was captured from (the operator names the broker and the topic prefix; a recording does
 *  not know them) with the consumed half-open offset ranges, each governed definition as {@code recipe/<templateRef>} and the mapping
 *  release, both with their version and SHA-256 in the standard version facet.</li>
 *  <li>Outputs: the journals, which this harness writes to files; their namespace is therefore {@code forseti://<scope>} and not Kafka's.
 *  Only {@code COMPLETE} names them, with each file's SHA-256.</li></ul>
 *  Wall-clock times appear here only; {@code run.json} stays free of them. */
public final class Lineage {
    static final String PRODUCER = "https://github.com/yggdrasil-iiot/forseti";
    static final String FACETS = "https://raw.githubusercontent.com/yggdrasil-iiot/forseti/main/schemas/lineage-facets-1.0.0.schema.json#/$defs/";
    private static final String SPEC = "https://openlineage.io/spec/";
    private static final Pattern KAFKA = Pattern.compile("kafka://[A-Za-z0-9.-]+:[0-9]{1,5}");

    private final Path file;
    private final String kafka, prefix;
    private final Clock clock;
    private String runId, scope;                 // null until start
    private boolean started;                     // START is written
    private ObjectNode job, pinsFacet;
    private ArrayNode inputs;

    /** @param kafka the OpenLineage namespace of the input topics, {@code kafka://<host>:<port>}
     *  @param prefix the prefix the captured topics carried, or null */
    public Lineage(Path file, String kafka, String prefix, Clock clock) {
        if (!KAFKA.matcher(kafka).matches()) throw new IllegalArgumentException("--lineage-kafka " + kafka + ": kafka://<host>:<port>");
        this.file = file; this.kafka = kafka; this.prefix = prefix == null ? "" : prefix; this.clock = clock;
    }

    void start(Generation g, String registeredRowSha256, String scope, Pins pins, Map<String, List<Integer>> subscribed) {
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

    void complete(Path out, String recordingManifestSha256, Map<String, Map<Integer, CutLog.Range>> ranges) {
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
        for (String topic : names(journals)) {
            ObjectNode d = dataset(outputs, "forseti://" + scope, topic), files = Json.object(), journal = facet("Journal");
            version(d, runId);
            for (String f : names(journals.resolve(topic))) files.put(f, sha256(journals.resolve(topic).resolve(f)));
            journal.set("files", files);
            d.putObject("outputFacets").set("forseti_journal", journal);
        }
        emit("COMPLETE", pins, in, outputs, null);
    }

    /** Closes a run whose START is written as failed; nothing for any other. */
    void fail(Throwable cause) {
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

    private static String sha256(Path f) {
        try { return Canonical.digestOf(Files.readAllBytes(f)); } catch (IOException e) { throw new UncheckedIOException(e); }
    }
}
