package yggdrasil.forseti.core.stage1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Pattern;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.journal.Disposition;
import yggdrasil.forseti.core.rules.RuleSet;

/** The devices that send joining (tightening) records under Muninn's Q-wire event v2 (docs/contracts/upstream/q-wire-event-v2.md, a
 *  draft), each with the members of its governed definition. A joining record is an event, never a sample: {@link Routing} judges it here
 *  by itself, and its station receives a sound one only for {@link JoiningResults}. The bridge has refused what one message shows by itself; what can still be read from the
 *  {@code ot.messages} record is checked again (E30, E31), with the completeness and the types only an owner of the definition can check. */
public final class JoiningDevices {
    public static final JoiningDevices NONE = new JoiningDevices(Map.of());

    static final String RESULT = "joining-result", INTAKE = "intake-coverage", DECLARATION = "declaration";
    static final String ENTRY = "Intake/Entry", REASON = "Intake/Reason", CONFIG = "Intake/ConfigSha256";

    private record Metric(String type, boolean mayBeMissing) {}
    /** One judgement: the reason and the refs of the ledger row. */
    record Verdict(Disposition.Reason reason, ObjectNode refs) {}

    private static final Metric TEXT = new Metric("String", false), OPTIONAL_TEXT = new Metric("String", true);
    /** The contract's intake table: entry to its exact metrics. */
    private static final Map<String, Map<String, Metric>> INTAKE_TABLE = Map.of(
        "opened", Map.of(ENTRY, TEXT, CONFIG, TEXT),
        "idle", Map.of(ENTRY, TEXT),
        "lost", Map.of(ENTRY, TEXT, REASON, TEXT),
        "rejected", Map.of(ENTRY, TEXT, REASON, TEXT, "Intake/EventTime", new Metric("Int64", true), "Intake/ResultId", OPTIONAL_TEXT, "Intake/SequenceNumber", OPTIONAL_TEXT));
    private static final Map<String, String> ROLES = Map.of(JoiningResults.VEHICLE, "String", JoiningResults.SEQUENCE, "String", JoiningResults.SIMULATED, "Boolean",
        JoiningResults.OFFLINE, "Boolean");
    /** Integer type to its bits, negative when signed. */
    private static final Map<String, Integer> INTEGERS = Map.of("Int8", -8, "Int16", -16, "Int32", -32, "Int64", -64, "UInt8", 8, "UInt16", 16, "UInt32", 32, "UInt64", 64);
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"), SHA256 = Pattern.compile("[0-9a-f]{64}");

    private final Map<String, Map<String, Metric>> members;   // device -> member of a result -> its type

    private JoiningDevices(Map<String, Map<String, Metric>> members) { this.members = members; }

    /** {@code definitions}: device to the text of its governed definition (a recording's {@code joiningDefinitions}; absent: none). The
     *  text must have the digest the rule set pins for the device, so the generation's pins cover it. A device with a member in the rule is
     *  a sample device and is refused, and so is one under no station of the rule: no visit could take its results. */
    public static JoiningDevices of(JsonNode definitions, RuleSet rules) {
        if (definitions == null || definitions.isMissingNode() || definitions.isNull()) return NONE;
        if (!definitions.isObject()) throw new IllegalArgumentException("joiningDefinitions is not an object");
        JsonNode pins = rules.pins().get("definitions");
        Map<String, Map<String, Metric>> all = new TreeMap<>();
        definitions.fields().forEachRemaining(e -> {
            String device = e.getKey(), at = "joiningDefinitions " + device + ": ";
            if (!e.getValue().isTextual() || !Canonical.digestOf(e.getValue().textValue().getBytes(StandardCharsets.UTF_8)).equals(pins.path(device).path("sha256").asText()))
                throw new IllegalArgumentException(at + "not the definition pinned for it");
            if (rules.members().equipment().contains(device)) throw new IllegalArgumentException(at + "a device of the rule's members");
            if (rules.hierarchy().stationOf(rules.attribution().stations(), device).isEmpty()) throw new IllegalArgumentException(at + "under no station of the rule");
            JsonNode list = Json.read(e.getValue().textValue().getBytes(StandardCharsets.UTF_8)).path("members");
            if (!list.isArray()) throw new IllegalArgumentException(at + "not a governed definition");
            Map<String, Metric> types = new TreeMap<>();
            for (JsonNode m : list) {
                String name = Json.text(m, "name");
                // E8: any member may be missing. A name under Intake/ is reserved.
                if (name.startsWith("Intake/") || types.put(name, new Metric(Json.text(m, "type"), true)) != null) throw new IllegalArgumentException(at + "member " + name);
            }
            if (!OPTIONAL_TEXT.equals(types.get("ResultId")) || !new Metric("Boolean", true).equals(types.get("IsPartial")))   // E10
                throw new IllegalArgumentException(at + "ResultId or IsPartial");
            ROLES.forEach((name, type) -> { if (types.containsKey(name) && !types.get(name).type().equals(type)) throw new IllegalArgumentException(at + name + " is not a " + type); });
            all.put(device, types);
        });
        return new JoiningDevices(all);
    }

    public boolean contains(String device) { return members.containsKey(device); }
    public boolean isEmpty() { return members.isEmpty(); }
    /** Whether this version of the contract has the intake entry. */
    static boolean knows(String entry) { return entry != null && INTAKE_TABLE.containsKey(entry); }

    /** Judges one record of a registered device; {@code value} has parsed as a process message, so its metrics are named and distinct. */
    Verdict judge(String device, JsonNode value) {
        String kind = value.path("recordKind").textValue();
        if (kind == null || kind.equals(DECLARATION)) return broken("recordKind");
        String stream = value.path("sampleStream").textValue();
        if (stream == null || !UUID.matcher(stream).matches()) return broken("sampleStream");
        Map<String, JsonNode> metrics = new TreeMap<>();
        BigInteger time = null;
        for (JsonNode m : value.path("members")) {
            JsonNode t = m.path("sourceTs");
            if (!t.isIntegralNumber() || t.bigIntegerValue().signum() < 0 || t.bigIntegerValue().compareTo(BigInteger.valueOf(Json.MAX_SAFE)) > 0) return broken("sourceTs");
            if (time != null && !time.equals(t.bigIntegerValue())) return broken("sourceTs");
            time = t.bigIntegerValue();
            metrics.put(m.path("metric").textValue(), m);
        }
        if (time == null) return broken("sourceTs");
        ObjectNode refs = Json.object().put("recordKind", kind);
        Map<String, Metric> table;
        if (kind.equals(RESULT)) table = members.get(device);
        else if (kind.equals(INTAKE)) {
            JsonNode entry = metrics.get(ENTRY);
            if (entry == null || !"String".equals(entry.path("type").textValue()) || !entry.path("value").isTextual()) return broken(ENTRY);
            refs.put("entry", entry.get("value").textValue());
            table = INTAKE_TABLE.get(entry.get("value").textValue());
            if (table == null) return new Verdict(Disposition.Reason.NOT_UNDERSTOOD, refs);
        } else return new Verdict(Disposition.Reason.NOT_UNDERSTOOD, refs);
        if (!metrics.keySet().equals(table.keySet())) return broken("members");
        for (Map.Entry<String, JsonNode> e : metrics.entrySet()) {
            Metric want = table.get(e.getKey());
            JsonNode v = e.getValue().path("value");
            boolean missing = v.isMissingNode() || v.isNull();
            if (!want.type().equals(e.getValue().path("type").textValue()) || !(missing ? want.mayBeMissing() : fits(v, want.type()))) return broken(e.getKey());
        }
        if (table.containsKey(CONFIG) && !SHA256.matcher(metrics.get(CONFIG).get("value").textValue()).matches()) return broken(CONFIG);
        if (table.containsKey(REASON)) refs.put("intakeReason", metrics.get(REASON).get("value").textValue());
        return new Verdict(Disposition.Reason.OUTSIDE_SAMPLE_RULES, refs);
    }

    private static Verdict broken(String check) { return new Verdict(Disposition.Reason.SCHEMA_INVALID, Json.object().put("check", check)); }

    private static boolean fits(JsonNode v, String type) {
        if (type.equals("String")) return v.isTextual();
        if (type.equals("Boolean")) return v.isBoolean();
        Integer bits = INTEGERS.get(type);
        if (bits != null) return v.isIntegralNumber() && (bits < 0 ? v.bigIntegerValue().bitLength() < -bits : v.bigIntegerValue().signum() >= 0 && v.bigIntegerValue().bitLength() <= bits);
        if (type.equals("Float") || type.equals("Double")) return v.isNumber() && Double.isFinite(v.doubleValue());
        return true;
    }
}
