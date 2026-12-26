package yggdrasil.forseti.core.stage1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Pattern;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.Inputs;

/** Rule sheet S13: what the joining records of a station's devices (Q-wire event v2) show together. Three kinds of row, keyed by
 *  {@code kind}: a {@code result} per ResultId (E28's conclusion and the visit it belongs to), an {@code intake} per record that reports
 *  something about the intake, and one {@code coverage} per device with the numbers that are missing. No row says that every result
 *  arrived (E33). A record whose number carries two contents proves nothing (W23): its rows stay and lose it. The rows are a function of
 *  the set of records and visits, never of the order of arrival; no record is ever dropped from the state, since any later one may still
 *  conflict with it. */
final class JoiningResults {
    private JoiningResults() {}

    static final String RESULT = JoiningDevices.RESULT, INTAKE = JoiningDevices.INTAKE;
    /** The members read here, by the names the first real definition has yet to confirm ({@link JoiningDevices} checks their types). */
    static final String VEHICLE = "VehicleId", SEQUENCE = "SequenceNumber", SIMULATED = "IsSimulated", OFFLINE = "IsGeneratedOffline";
    private static final Pattern DECIMAL = Pattern.compile("0|[1-9][0-9]{0,19}");
    private static final BigInteger UINT64_MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final Comparator<JsonNode> BY_BYTES = (a, b) -> Arrays.compareUnsigned(Canonical.bytes(a), Canonical.bytes(b));
    private static final Comparator<String> BY_UTF8 = (a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));

    /** One stored record: its identity (W10), the digest of its content (W11) and, when it is understood and not {@code idle}, its
     *  metrics as {@code name -> {type, value}} with the values of {@link #plain}; null otherwise. */
    record Joined(String group, String edge, String device, String stream, long seq, String kind, boolean understood, long time, String content, ObjectNode metrics) {
        String key() {
            ObjectNode k = Json.object().put("group", group).put("edge", edge).put("device", device).put("sampleStream", stream);
            return VisitClaim.text(Json.putSafe(k, "sampleSeq", seq).put("content", content));
        }
        JsonNode get(String metric) { return metrics == null ? NullNode.instance : metrics.path(metric).path("value"); }
        String text(String metric) { return get(metric).textValue(); }
        /** The ResultId that names one result; null when absent, empty or {@code NA}. */
        String resultId() { String r = text("ResultId"); return r == null || r.isEmpty() || r.equals("NA") ? null : r; }
        /** The event {@code Time}; of a rejected one null when missing or outside the integers a row can carry. */
        Long happened() {
            if (kind.equals(RESULT)) return time;
            String t = text("Intake/EventTime");
            if (t == null) return null;
            BigInteger v = new BigInteger(t);
            return v.signum() < 0 || v.compareTo(BigInteger.valueOf(Json.MAX_SAFE)) > 0 ? null : v.longValue();
        }
        BigInteger sequence() {
            String s = text(kind.equals(RESULT) ? SEQUENCE : "Intake/SequenceNumber");
            if (s == null || !DECIMAL.matcher(s).matches()) return null;
            BigInteger v = new BigInteger(s);
            return v.compareTo(UINT64_MAX) > 0 ? null : v;
        }
    }
    /** What attribution reads of a visit: its window {@code [from, to)}, {@code to} null while unbounded. */
    record Visit(ObjectNode ref, String unitId, long from, Long to, boolean retracted) {
        boolean inside(long t) { return t >= from && (to == null || t < to); }
    }
    record Out(ObjectNode key, ObjectNode body) {}

    /** The stored form of a record the door found sound or did not understand. */
    static Joined of(Inputs.InputRecord r) {
        JsonNode v = r.value();
        String kind = v.get("recordKind").textValue();
        ObjectNode content = Json.object().put("recordKind", kind), of = content.putObject("members"), metrics = Json.object();
        for (JsonNode m : v.get("members")) {
            String name = m.get("metric").textValue(), type = m.path("type").textValue();
            ObjectNode c = of.putObject(name);
            for (String f : List.of("type", "value", "missingReason", "uaStatusCode", "quality", "sourceTs", "serverTs")) c.set(f, plain(m.path(f), f.equals("value") ? type : null));
            metrics.putObject(name).put("type", type).set("value", c.get("value"));
        }
        String entry = metrics.path(JoiningDevices.ENTRY).path("value").textValue();
        boolean understood = kind.equals(RESULT) || (kind.equals(INTAKE) && JoiningDevices.knows(entry));
        return new Joined(v.get("group").textValue(), v.get("edge").textValue(), v.get("device").textValue(), v.get("sampleStream").textValue(), v.get("sampleSeq").longValue(), kind,
            understood, v.get("members").get(0).get("sourceTs").longValue(), Canonical.digest(content), understood && !"idle".equals(entry) ? metrics : null);
    }

    /** A value as the rows carry and compare it: an integer as its decimal digits unless its type is a floating one (a UInt64 is not
     *  safe as a JSON number), any other number as a binary64. */
    static JsonNode plain(JsonNode v, String type) {
        if (v.isMissingNode() || v.isNull()) return NullNode.instance;
        if (v.isIntegralNumber() && !"Float".equals(type) && !"Double".equals(type)) return TextNode.valueOf(v.bigIntegerValue().toString());
        if (v.isNumber()) {
            double d = v.doubleValue();
            return Double.isFinite(d) ? DoubleNode.valueOf(d) : TextNode.valueOf(d > 0 ? "Infinity" : "-Infinity");
        }
        if (v.isArray()) { ArrayNode a = Json.JSON.createArrayNode(); v.forEach(x -> a.add(plain(x, null))); return a; }
        if (v.isObject()) { ObjectNode o = Json.object(); v.fields().forEachRemaining(e -> o.set(e.getKey(), plain(e.getValue(), null))); return o; }
        return v;
    }

    // ===================================================================================================== the rows

    /** Every row of the station. */
    static List<Out> rows(Collection<Joined> records, List<Visit> visits) {
        Map<List<String>, List<Joined>> devices = new LinkedHashMap<>();
        for (Joined r : records) devices.computeIfAbsent(List.of(r.group(), r.edge(), r.device()), k -> new ArrayList<>()).add(r);
        Map<String, List<Visit>> byUnit = new HashMap<>();
        for (Visit v : visits) if (v.unitId() != null) byUnit.computeIfAbsent(v.unitId(), k -> new ArrayList<>()).add(v);
        List<Out> out = new ArrayList<>();
        for (Map.Entry<List<String>, List<Joined>> d : devices.entrySet()) {
            Map<String, TreeMap<Long, List<Joined>>> streams = new TreeMap<>();
            for (Joined r : d.getValue()) streams.computeIfAbsent(r.stream(), k -> new TreeMap<>()).computeIfAbsent(r.seq(), k -> new ArrayList<>()).add(r);
            Map<String, List<Joined>> results = new LinkedHashMap<>();
            List<Joined> live = new ArrayList<>();
            streams.forEach((stream, numbers) -> numbers.forEach((seq, claims) -> {   // one entry per content, so two entries are a conflict
                boolean sound = claims.size() == 1, reports = false;
                for (Joined r : claims) {
                    if (r.metrics() == null) continue;
                    if (sound) live.add(r);
                    if (r.kind().equals(RESULT) && r.resultId() != null) {
                        List<Joined> l = results.computeIfAbsent(r.resultId(), k -> new ArrayList<>());
                        if (sound) l.add(r);
                    } else reports = true;
                }
                if (reports) out.add(new Out(Json.putSafe(key("intake", d.getKey()).put("sampleStream", stream), "sampleSeq", seq), intake(sound ? claims.get(0) : null, visits)));
            }));
            results.forEach((id, l) -> out.add(new Out(key("result", d.getKey()).put("resultId", id), result(l, visits, byUnit))));
            out.add(new Out(key("coverage", d.getKey()), coverage(streams, live)));
        }
        return out;
    }

    private static ObjectNode key(String kind, List<String> source) {
        return Json.object().put("kind", kind).put("group", source.get(0)).put("edge", source.get(1)).put("device", source.get(2));
    }

    private static final class Content {
        final boolean partial;
        final ArrayNode members;
        final TreeSet<Long> times = new TreeSet<>();
        final List<Joined> records = new ArrayList<>();
        Content(boolean partial, ArrayNode members) { this.partial = partial; this.members = members; }
        JsonNode get(String name) { for (JsonNode m : members) if (m.get("name").textValue().equals(name)) return m.get("value"); return NullNode.instance; }
    }
    private record Place(Visit visit, String reason) {}

    private static ObjectNode result(List<Joined> records, List<Visit> visits, Map<String, List<Visit>> byUnit) {
        TreeMap<String, Content> contents = new TreeMap<>();
        for (Joined r : records) {
            boolean partial = r.get("IsPartial").asBoolean(false);   // missing: final (E10)
            TreeMap<String, JsonNode> sorted = new TreeMap<>(BY_UTF8);
            r.metrics().fields().forEachRemaining(e -> { if (!e.getKey().equals("IsPartial")) sorted.put(e.getKey(), e.getValue()); });
            ArrayNode members = Json.JSON.createArrayNode();
            sorted.forEach((name, m) -> { ObjectNode x = members.addObject().put("name", name); x.set("type", m.get("type")); x.set("value", m.get("value")); });
            ObjectNode id = Json.object().put("partial", partial);
            id.set("members", members);
            Content c = contents.computeIfAbsent(Canonical.digest(id), k -> new Content(partial, members));
            c.times.add(r.time());
            c.records.add(r);
        }
        List<Content> finals = contents.values().stream().filter(c -> !c.partial).toList();
        String conclusion;
        Content used = null;
        if (contents.isEmpty()) conclusion = "withdrawn";
        else if (contents.size() == 1) { conclusion = "one-result"; used = contents.firstEntry().getValue(); }
        else if (finals.size() == 1) { conclusion = "final-used"; used = finals.get(0); }
        else conclusion = finals.isEmpty() ? "partials-kept" : "result-conflict";
        String vehicle = used == null ? null : used.get(VEHICLE).textValue();
        if (vehicle != null && vehicle.isEmpty()) vehicle = null;
        Place place;
        if (used == null) place = new Place(null, "undecided");
        else if (used.get(SIMULATED).asBoolean(false)) place = new Place(null, "simulated");
        else if (vehicle == null) place = new Place(null, "no-vehicle");
        else {
            place = null;
            for (long t : used.times) {
                Place p = place(vehicle, t, visits, byUnit);
                if (place == null) place = p;
                else if (place.visit() != p.visit() || !Objects.equals(place.reason(), p.reason())) { place = new Place(null, "ambiguous"); break; }
            }
        }
        ObjectNode b = Json.object().put("conclusion", conclusion).put("state", place.visit() == null ? "unattributed" : "attributed").put("reason", place.reason());
        b.set("attributedTo", place.visit() == null ? NullNode.instance : place.visit().ref().deepCopy());
        b.put("vehicleId", vehicle);
        b.set("simulated", used == null ? NullNode.instance : used.get(SIMULATED));
        b.set("generatedOffline", used == null ? NullNode.instance : used.get(OFFLINE));
        ArrayNode a = b.putArray("contents");
        for (Content c : contents.values()) {
            ObjectNode x = a.addObject().put("partial", c.partial).put("used", c == used);
            ArrayNode times = x.putArray("eventTimes"), rs = x.putArray("records");
            c.times.forEach(times::add);
            c.records.sort(Comparator.comparing(Joined::stream).thenComparing(Joined::seq));
            for (Joined r : c.records) Json.putSafe(rs.addObject().put("sampleStream", r.stream()), "sampleSeq", r.seq());
            x.set("members", c.members);
        }
        return b;
    }

    /** The visit of one event time for the vehicle the result names: the vehicle number decides, the time only confirms it. */
    private static Place place(String vehicle, long t, List<Visit> visits, Map<String, List<Visit>> byUnit) {
        Visit found = null;
        boolean valid = false, retracted = false;
        for (Visit v : byUnit.getOrDefault(vehicle, List.of())) {
            valid |= !v.retracted();
            if (!v.inside(t)) continue;
            if (v.retracted()) { retracted = true; continue; }
            if (found != null) return new Place(null, "ambiguous");
            found = v;
        }
        if (found != null) return new Place(found, null);
        for (Visit v : visits) if (!v.retracted() && v.inside(t)) return new Place(null, "vehicle-mismatch");
        return new Place(null, retracted ? "visit-retracted" : valid ? "outside-visit" : "no-visit");
    }

    /** {@code r} null: the record's number is in conflict. A visit a rejected result may belong to is listed at both ends of its window,
     *  so none is left out (E27). */
    private static ObjectNode intake(Joined r, List<Visit> visits) {
        ObjectNode b = Json.object().put("conclusion", r == null ? "withdrawn" : "reported");
        boolean result = r != null && r.kind().equals(RESULT);
        b.put("entry", r == null ? null : result ? "result-without-id" : r.text(JoiningDevices.ENTRY));
        b.put("intakeReason", r == null ? null : r.text(JoiningDevices.REASON));
        b.put("configSha256", r == null ? null : r.text(JoiningDevices.CONFIG));
        Long t = r == null ? null : r.happened();
        Stage1State.putLong(b, "eventTime", t);
        b.put("resultId", r == null ? null : r.text(result ? "ResultId" : "Intake/ResultId"));
        b.put("sequenceNumber", r == null ? null : r.text(result ? SEQUENCE : "Intake/SequenceNumber"));
        List<JsonNode> refs = new ArrayList<>();
        if (t != null) for (Visit v : visits) if (!v.retracted() && (v.inside(t) || t.equals(v.to()))) refs.add(v.ref().deepCopy());
        refs.sort(BY_BYTES);
        b.putArray("visits").addAll(refs);
        return b;
    }

    /** A hole in {@code sampleSeq} is a record that did not arrive; a hole in {@code SequenceNumber} between two results in event-time
     *  order is only a hint (E29): a number that came late, a rejected one's and a counter that started again make none. */
    private static ObjectNode coverage(Map<String, TreeMap<Long, List<Joined>>> streams, List<Joined> live) {
        ObjectNode b = Json.object();
        ArrayNode a = b.putArray("streams");
        streams.forEach((stream, numbers) -> {
            ObjectNode x = Json.putSafe(a.addObject().put("sampleStream", stream), "highest", numbers.lastKey());
            Ranges missing = new Ranges(), conflicts = new Ranges(), unread = new Ranges();
            long next = 0;
            for (Map.Entry<Long, List<Joined>> e : numbers.entrySet()) {
                long n = e.getKey();
                if (n > next) missing.add(next, n - 1);
                next = n + 1;
                if (e.getValue().size() > 1) conflicts.add(n, n);
                else if (!e.getValue().get(0).understood()) unread.add(n, n);
            }
            x.set("missing", missing.json); x.set("conflicts", conflicts.json); x.set("notUnderstood", unread.json);
        });
        TreeSet<BigInteger> have = new TreeSet<>();
        TreeMap<Long, TreeSet<BigInteger>> points = new TreeMap<>();
        for (Joined r : live) {
            BigInteger s = r.sequence();
            if (s == null) continue;
            have.add(s);
            if (r.happened() != null) points.computeIfAbsent(r.happened(), k -> new TreeSet<>()).add(s);
        }
        // the open intervals between neighbours in time, by their lower end; their union less the numbers there is what is missing
        TreeMap<BigInteger, BigInteger> jumps = new TreeMap<>();
        BigInteger last = null;
        for (TreeSet<BigInteger> at : points.values()) for (BigInteger s : at) {
            if (last != null && s.subtract(last).compareTo(BigInteger.ONE) > 0) jumps.merge(last, s, BigInteger::max);
            last = s;
        }
        ArrayNode gaps = b.putArray("sequenceGaps");
        BigInteger reached = null;
        for (Map.Entry<BigInteger, BigInteger> j : jumps.entrySet()) {
            BigInteger lo = reached == null ? j.getKey() : reached.max(j.getKey()), hi = j.getValue();
            // both ends are numbers received, so are lo and hi: every hole lies between two neighbours of have
            while (lo.compareTo(hi) < 0) {
                BigInteger up = have.higher(lo);
                if (up.subtract(lo).compareTo(BigInteger.ONE) > 0) gaps.addObject().put("from", lo.add(BigInteger.ONE).toString()).put("to", up.subtract(BigInteger.ONE).toString());
                lo = up;
            }
            reached = reached == null ? hi : reached.max(hi);
        }
        return b;
    }

    /** Ascending numbers and ranges as disjoint, inclusive {@code {from, to}}. */
    private static final class Ranges {
        final ArrayNode json = Json.JSON.createArrayNode();
        private long to = Long.MIN_VALUE;
        void add(long from, long upTo) {
            if (!json.isEmpty() && from == to + 1) Json.putSafe((ObjectNode) json.get(json.size() - 1), "to", upTo);
            else Json.putSafe(Json.putSafe(json.addObject(), "from", from), "to", upTo);
            to = upTo;
        }
    }
}
