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
 *  the set of kept records and visits, never of the order of arrival. A record is kept until no visit that could hold its event time can
 *  still come or change ({@link Stage1}) and no record that shares its number or its result is; then its result and intake rows stay as
 *  they are and only its numbers are kept ({@link Numbers}). A record that comes after its time, or whose number or result has left, does
 *  not touch those rows: it is reported as {@code late}. */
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
        /** The later of the record's own time and the event time that ties it to visits (a rejected one has both): whether it is late and how long it stays go by it. */
        long last() { Long t = happened(); return t == null ? time : Math.max(time, t); }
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
        /** With both ends: what an intake row names, and what a record waits for. */
        boolean touches(long t) { return t >= from && (to == null || t <= to); }
    }
    record Out(ObjectNode key, ObjectNode body) {}
    /** A late record and the input that brought it; its row is written at the cut close. */
    record Late(Joined record, ObjectNode cause, yggdrasil.forseti.core.journal.Envelope.Trigger trigger) {}

    /** A set of numbers as disjoint, ascending, inclusive ranges. */
    static final class NumberSet {
        private static final BigInteger ONE = BigInteger.ONE;
        private final TreeMap<BigInteger, BigInteger> ranges = new TreeMap<>();
        boolean contains(long n) { return contains(BigInteger.valueOf(n)); }
        private boolean contains(BigInteger n) { Map.Entry<BigInteger, BigInteger> e = ranges.floorEntry(n); return e != null && e.getValue().compareTo(n) >= 0; }
        long highest() { return ranges.lastEntry().getValue().longValueExact(); }
        NumberSet add(long n) { return add(BigInteger.valueOf(n)); }
        NumberSet add(BigInteger n) { return add(n, n); }
        NumberSet add(BigInteger from, BigInteger to) {
            Map.Entry<BigInteger, BigInteger> e = ranges.floorEntry(from);
            if (e != null && e.getValue().compareTo(from.subtract(ONE)) >= 0) from = e.getKey();
            for (e = ranges.ceilingEntry(from); e != null && e.getKey().compareTo(to.add(ONE)) <= 0; e = ranges.ceilingEntry(from)) { to = to.max(e.getValue()); ranges.remove(e.getKey()); }
            ranges.put(from, to);
            return this;
        }
        NumberSet addAll(NumberSet other) { other.ranges.forEach(this::add); return this; }
        void remove(long n) { if (contains(n)) { NumberSet less = minus(new NumberSet().add(n)); ranges.clear(); ranges.putAll(less.ranges); } }
        /** The numbers of this set that are not in the other. */
        NumberSet minus(NumberSet other) {
            NumberSet m = new NumberSet();
            ranges.forEach((from, to) -> {
                BigInteger at = from;
                Map.Entry<BigInteger, BigInteger> e = other.ranges.floorEntry(from);
                if (e == null || e.getValue().compareTo(from) < 0) e = other.ranges.higherEntry(from);
                for (; e != null && e.getKey().compareTo(to) <= 0; e = other.ranges.higherEntry(e.getKey())) {
                    if (at.compareTo(e.getKey()) < 0) m.ranges.put(at, e.getKey().subtract(ONE));
                    at = e.getValue().add(ONE);
                }
                if (at.compareTo(to) <= 0) m.ranges.put(at, to);
            });
            return m;
        }
        /** The numbers from 0 to the highest that are not in the set. */
        NumberSet missing() { return new NumberSet().add(BigInteger.ZERO, ranges.lastEntry().getValue()).minus(this); }
        ArrayNode toJson() {
            ArrayNode a = Json.JSON.createArrayNode();
            ranges.forEach((from, to) -> Json.putSafe(Json.putSafe(a.addObject(), "from", from.longValueExact()), "to", to.longValueExact()));
            return a;
        }
        /** For numbers above the safe integers of JSON: as decimal digits. */
        ArrayNode toText() {
            ArrayNode a = Json.JSON.createArrayNode();
            ranges.forEach((from, to) -> a.addObject().put("from", from.toString()).put("to", to.toString()));
            return a;
        }
        static NumberSet fromJson(JsonNode a) {
            NumberSet s = new NumberSet();
            for (JsonNode r : a) s.ranges.put(end(r, "from"), end(r, "to"));
            return s;
        }
        private static BigInteger end(JsonNode r, String name) {
            return r.get(name).isTextual() ? new BigInteger(r.get(name).textValue()) : BigInteger.valueOf(Json.safeLong(r.get(name), name, Json.NON_NEGATIVE));
        }
    }
    /** What stays of the records of one stream that are no longer kept: their numbers ({@code settled}), which of those had two contents or
     *  were not understood, the numbers of the records that came late, and every {@code SequenceNumber} seen in them ({@code sequences}). */
    static final class Numbers {
        final String group, edge, device, stream;
        final NumberSet settled, conflicts, unread, late, sequences;
        Numbers(String group, String edge, String device, String stream, NumberSet settled, NumberSet conflicts, NumberSet unread, NumberSet late, NumberSet sequences) {
            this.group = group; this.edge = edge; this.device = device; this.stream = stream;
            this.settled = settled; this.conflicts = conflicts; this.unread = unread; this.late = late; this.sequences = sequences;
        }
        static Numbers of(Joined r) {
            return new Numbers(r.group(), r.edge(), r.device(), r.stream(), new NumberSet(), new NumberSet(), new NumberSet(), new NumberSet(), new NumberSet());
        }
        List<String> source() { return List.of(group, edge, device); }
        void late(Joined r) { late.add(r.seq()); saw(r); }
        /** The records of one number that leave together. */
        void settle(List<Joined> claims) {
            long seq = claims.get(0).seq();
            settled.add(seq);
            if (claims.size() > 1) conflicts.add(seq);
            else if (!claims.get(0).understood()) unread.add(seq);
            else saw(claims.get(0));
        }
        private void saw(Joined r) { BigInteger s = r.metrics() == null ? null : r.sequence(); if (s != null) sequences.add(s); }
    }
    static String streamKey(Joined r) {
        return VisitClaim.text(Json.object().put("group", r.group()).put("edge", r.edge()).put("device", r.device()).put("sampleStream", r.stream()));
    }
    static ObjectNode resultKey(Joined r) { return key("result", List.of(r.group(), r.edge(), r.device())).put("resultId", r.resultId()); }

    /** Which records can go: those whose every companion is {@code done} too. Records of one number are companions, and so are those of one
     *  result: a row loses all its records at once or none, so it stays as it is. */
    static List<Joined> settled(Collection<Joined> records, java.util.function.Predicate<Joined> done) {
        Map<Joined, Boolean> of = new IdentityHashMap<>();
        boolean any = false;
        for (Joined r : records) { boolean d = done.test(r); of.put(r, d); any |= d; }
        if (!any) return List.of();
        Map<List<Object>, List<Object>> parent = new HashMap<>();
        for (Joined r : records) if (r.kind().equals(RESULT) && r.resultId() != null) {
            List<Object> a = root(parent, number(r)), b = root(parent, List.of(r.group(), r.edge(), r.device(), r.resultId()));
            if (!a.equals(b)) parent.put(a, b);
        }
        Set<List<Object>> open = new HashSet<>();
        for (Joined r : records) if (!of.get(r)) open.add(root(parent, number(r)));
        List<Joined> gone = new ArrayList<>();
        for (Joined r : records) if (!open.contains(root(parent, number(r)))) gone.add(r);
        return gone;
    }
    private static List<Object> number(Joined r) { return List.of(r.group(), r.edge(), r.device(), r.stream(), r.seq()); }
    private static List<Object> root(Map<List<Object>, List<Object>> parent, List<Object> x) {
        List<Object> top = x;
        for (List<Object> p = parent.get(top); p != null; p = parent.get(top)) top = p;
        while (!x.equals(top)) x = parent.put(x, top);
        return top;
    }

    /** The row of a late record, null when it only has a number to report ({@code idle}, or not understood). */
    static Out late(Joined r) {
        if (r.metrics() == null) return null;
        ObjectNode b = intake(r, List.of()).put("conclusion", "late");
        if (r.kind().equals(RESULT) && r.resultId() != null) b.put("entry", "result");
        return new Out(Json.putSafe(key("intake", List.of(r.group(), r.edge(), r.device())).put("sampleStream", r.stream()), "sampleSeq", r.seq()), b);
    }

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

    /** The records of each device, by stream and number. */
    private static Map<List<String>, Map<String, TreeMap<Long, List<Joined>>>> byNumber(Collection<Joined> records) {
        Map<List<String>, Map<String, TreeMap<Long, List<Joined>>>> devices = new LinkedHashMap<>();
        for (Joined r : records) devices.computeIfAbsent(List.of(r.group(), r.edge(), r.device()), k -> new TreeMap<>())
            .computeIfAbsent(r.stream(), k -> new TreeMap<>()).computeIfAbsent(r.seq(), k -> new ArrayList<>()).add(r);
        return devices;
    }

    /** The result and intake rows the kept records make. */
    static List<Out> rows(Collection<Joined> records, List<Visit> visits) {
        Map<String, List<Visit>> byUnit = new HashMap<>();
        for (Visit v : visits) if (v.unitId() != null) byUnit.computeIfAbsent(v.unitId(), k -> new ArrayList<>()).add(v);
        List<Out> out = new ArrayList<>();
        byNumber(records).forEach((source, streams) -> {
            Map<String, List<Joined>> results = new LinkedHashMap<>();
            streams.forEach((stream, numbers) -> numbers.forEach((seq, claims) -> {   // one entry per content, so two entries are a conflict
                boolean sound = claims.size() == 1, reports = false;
                for (Joined r : claims) {
                    if (r.metrics() == null) continue;
                    if (r.kind().equals(RESULT) && r.resultId() != null) {
                        List<Joined> l = results.computeIfAbsent(r.resultId(), k -> new ArrayList<>());
                        if (sound) l.add(r);
                    } else reports = true;
                }
                if (reports) out.add(new Out(Json.putSafe(key("intake", source).put("sampleStream", stream), "sampleSeq", seq), intake(sound ? claims.get(0) : null, visits)));
            }));
            results.forEach((id, l) -> out.add(new Out(key("result", source).put("resultId", id), result(l, visits, byUnit))));
        });
        return out;
    }

    /** The coverage row of every device; {@code numbers}: what stays of the records no longer kept. */
    static List<Out> coverage(Collection<Joined> records, Collection<Numbers> numbers) {
        Map<List<String>, Map<String, TreeMap<Long, List<Joined>>>> devices = byNumber(records);
        Map<List<String>, Map<String, Numbers>> past = new HashMap<>();
        for (Numbers n : numbers) { past.computeIfAbsent(n.source(), k -> new HashMap<>()).put(n.stream, n); devices.computeIfAbsent(n.source(), k -> new TreeMap<>()); }
        List<Out> out = new ArrayList<>();
        devices.forEach((source, streams) -> {
            List<Joined> live = new ArrayList<>();
            streams.values().forEach(s -> s.values().forEach(claims -> { if (claims.size() == 1 && claims.get(0).metrics() != null) live.add(claims.get(0)); }));
            out.add(new Out(key("coverage", source), coverage(streams, past.getOrDefault(source, Map.of()), live)));
        });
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
        if (t != null) for (Visit v : visits) if (!v.retracted() && v.touches(t)) refs.add(v.ref().deepCopy());
        refs.sort(BY_BYTES);
        b.putArray("visits").addAll(refs);
        return b;
    }

    /** A hole in {@code sampleSeq} is a record that did not arrive; a hole in {@code SequenceNumber} between two results in event-time
     *  order is only a hint (E29): a number that came late, a rejected one's and a counter that started again make none. The results are
     *  the kept ones; the numbers of the others still count as seen. */
    private static ObjectNode coverage(Map<String, TreeMap<Long, List<Joined>>> streams, Map<String, Numbers> past, List<Joined> live) {
        ObjectNode b = Json.object();
        ArrayNode a = b.putArray("streams");
        TreeSet<String> all = new TreeSet<>(streams.keySet());
        all.addAll(past.keySet());
        for (String stream : all) {
            NumberSet seen = new NumberSet(), conflicts = new NumberSet(), unread = new NumberSet(), late = new NumberSet();
            Numbers p = past.get(stream);
            if (p != null) { seen.addAll(p.settled).addAll(p.late); conflicts.addAll(p.conflicts); unread.addAll(p.unread); late = p.late; }
            for (Map.Entry<Long, List<Joined>> e : streams.getOrDefault(stream, new TreeMap<>()).entrySet()) {
                seen.add(e.getKey());
                if (e.getValue().size() > 1) conflicts.add(e.getKey());
                else if (!e.getValue().get(0).understood()) unread.add(e.getKey());
            }
            ObjectNode x = Json.putSafe(a.addObject().put("sampleStream", stream), "highest", seen.highest());
            x.set("missing", seen.missing().toJson()); x.set("conflicts", conflicts.toJson()); x.set("notUnderstood", unread.toJson()); x.set("late", late.toJson());
        }
        NumberSet have = new NumberSet(), jumps = new NumberSet();
        for (Numbers p : past.values()) have.addAll(p.sequences);
        TreeMap<Long, TreeSet<BigInteger>> points = new TreeMap<>();
        for (Joined r : live) {
            BigInteger s = r.sequence();
            if (s == null) continue;
            have.add(s);
            if (r.happened() != null) points.computeIfAbsent(r.happened(), k -> new TreeSet<>()).add(s);
        }
        BigInteger last = null;
        for (TreeSet<BigInteger> at : points.values()) for (BigInteger s : at) {
            if (last != null && s.subtract(last).compareTo(BigInteger.ONE) > 0) jumps.add(last.add(BigInteger.ONE), s.subtract(BigInteger.ONE));
            last = s;
        }
        b.set("sequenceGaps", jumps.minus(have).toText());
        return b;
    }
}
