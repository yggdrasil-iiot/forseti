package yggdrasil.forseti.cli.harness;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import yggdrasil.forseti.cli.replay.OutputRecords;
import yggdrasil.forseti.cli.replay.ReplayTopics;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

/** The ODCS data contract of the output journals ({@code schemas/forseti-journals-1.0.0.odcs.json}, built in as a byte copy), whose
 *  digest the lineage events name on every output, and the check of journal lines against it. A record is described by the contract's
 *  schema object with its topic and kind ({@code customProperties} {@code topics} and {@code recordKind}: {@code row}, {@code delete} or
 *  {@code progress}).
 *  <p>The check is closed, which ODCS itself does not ask: a field the contract does not name is a problem, so the contract cannot fall
 *  behind the engine unnoticed. {@code required} means present and not null; an object's {@code logicalTypeOptions.required} names the
 *  fields that are present, null or not. A property without a {@code logicalType} takes any value. */
public final class JournalContract {
    public static final String FILE = "forseti-journals-1.0.0.odcs.json";
    private static final JournalContract BUILT_IN = load();

    private final String id, version, sha256;
    private final Map<String, JsonNode> objects = new HashMap<>();       // topic + ' ' + record kind
    private final Map<String, Pattern> patterns = new HashMap<>();

    private JournalContract(byte[] bytes) {
        JsonNode doc = Json.read(bytes);
        id = Json.text(doc, "id"); version = Json.text(doc, "version"); sha256 = Canonical.digestOf(bytes);
        for (JsonNode o : doc.path("schema")) {
            JsonNode topics = custom(o, "topics");
            for (JsonNode t : topics)
                if (objects.put(t.textValue() + " " + custom(o, "recordKind").textValue(), o) != null)
                    throw new IllegalStateException(FILE + " describes " + t + " twice");
        }
    }

    public static JournalContract builtIn() { return BUILT_IN; }

    public String id() { return id; }
    public String version() { return version; }
    /** SHA-256 of the contract file's bytes. */
    public String sha256() { return sha256; }
    /** Whether the contract describes the rows of {@code topic} (its name without a run's prefix). */
    public boolean describes(String topic) { return objects.containsKey(topic + " row"); }

    /** Where {@code line}, a journal line of {@code topic}, departs from the contract; empty when it does not. */
    public List<String> problems(String topic, JsonNode line) {
        String kind = switch (OutputRecords.kind(line.path("value"))) { case RECORD -> "row"; case DELETE -> "delete"; case PROGRESS -> "progress"; };
        JsonNode o = objects.get(topic + " " + kind);
        List<String> problems = new ArrayList<>();
        if (o == null) { problems.add("the contract has no " + kind + " of " + topic); return problems; }
        for (JsonNode p : o.path("properties")) property(p, line.get(p.path("name").textValue()), p.path("name").textValue(), problems);
        return problems;
    }

    /** The problems of every line under {@code run}'s {@code journals/} and {@code quarantine/}, each with its file and line; at most
     *  {@code limit}. */
    public List<String> problems(Path run, int limit) {
        List<String> problems = new ArrayList<>();
        try {
            for (Path topic : list(run.resolve("journals"))) file(topic.getFileName().toString(), topic, limit, problems);
            file(ReplayTopics.QUARANTINE, run.resolve("quarantine"), limit, problems);
        } catch (IOException e) { throw new UncheckedIOException(e); }
        return problems;
    }

    private void file(String topic, Path dir, int limit, List<String> problems) throws IOException {
        for (Path f : list(dir)) try (Stream<String> lines = Files.lines(f)) {
            int n = 0;
            for (Iterator<String> it = lines.iterator(); it.hasNext() && problems.size() < limit;) {
                n++;
                for (String p : problems(topic, OutputRecords.readValue(it.next().getBytes(StandardCharsets.UTF_8))))
                    problems.add(topic + "/" + f.getFileName() + ":" + n + " " + p);
            }
        }
    }

    private static List<Path> list(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) return List.of();
        try (Stream<Path> s = Files.list(dir)) { return s.sorted().toList(); }
    }

    private void property(JsonNode p, JsonNode v, String at, List<String> problems) {
        if (v == null || v.isNull()) {
            if (p.path("required").asBoolean()) problems.add(at + " is " + (v == null ? "absent" : "null"));
            return;
        }
        JsonNode options = p.path("logicalTypeOptions");
        String type = p.path("logicalType").asText("any");
        boolean ok = switch (type) {
            case "any" -> true;
            case "string" -> v.isTextual();
            case "integer" -> v.isIntegralNumber();
            case "number" -> v.isNumber();
            case "boolean" -> v.isBoolean();
            case "array" -> v.isArray();
            case "object", "map" -> v.isObject();
            default -> throw new IllegalStateException(FILE + ": " + at + " has the type " + type);
        };
        if (!ok) { problems.add(at + " is not of type " + type + ": " + shorten(v)); return; }
        if (options.has("minimum") && v.decimalValue().compareTo(options.get("minimum").decimalValue()) < 0) problems.add(at + " is below " + options.get("minimum") + ": " + v);
        if (options.has("pattern") && !patterns.computeIfAbsent(options.get("pattern").textValue(), Pattern::compile).matcher(v.textValue()).find())
            problems.add(at + " does not match " + options.get("pattern") + ": " + shorten(v));
        if (p.has("enum")) {
            boolean named = false;
            for (JsonNode e : p.get("enum")) named |= e.path("value").equals(v);
            if (!named) problems.add(at + " is not a value the contract lists: " + shorten(v));
        }
        if (p.has("items")) for (int i = 0; i < v.size(); i++) property(p.get("items"), v.get(i), at + "[" + i + "]", problems);
        if (p.has("map")) v.fields().forEachRemaining(e -> property(p.get("map").get("value"), e.getValue(), at + "." + e.getKey(), problems));
        if (p.has("properties")) {
            Set<String> named = new HashSet<>();
            for (JsonNode q : p.get("properties")) {
                String name = q.path("name").textValue();
                named.add(name);
                property(q, v.get(name), at + "." + name, problems);
            }
            for (JsonNode r : options.path("required")) if (!v.has(r.textValue()) && !requires(p, r.textValue())) problems.add(at + "." + r.textValue() + " is absent");
            v.fieldNames().forEachRemaining(n -> { if (!named.contains(n)) problems.add(at + "." + n + " is not in the contract"); });
        }
    }

    /** Whether {@code name} is itself {@code required}, so that its absence is already a problem. */
    private static boolean requires(JsonNode object, String name) {
        for (JsonNode q : object.path("properties")) if (name.equals(q.path("name").textValue())) return q.path("required").asBoolean();
        return false;
    }

    private static String shorten(JsonNode v) { String s = v.toString(); return s.length() > 80 ? s.substring(0, 80) + "..." : s; }

    private static JsonNode custom(JsonNode o, String property) {
        for (JsonNode c : o.path("customProperties")) if (property.equals(c.path("property").textValue())) return c.get("value");
        throw new IllegalStateException(FILE + ": " + o.path("name") + " has no " + property);
    }

    private static JournalContract load() {
        try (InputStream in = JournalContract.class.getResourceAsStream("/forseti/schemas/" + FILE)) {
            if (in == null) throw new IllegalStateException("no " + FILE + " in the build");
            return new JournalContract(in.readAllBytes());
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }
}
