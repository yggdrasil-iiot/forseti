package yggdrasil.forseti.cli.gate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Stream;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.cli.replay.CompletionReader;
import yggdrasil.forseti.cli.replay.ReplayTopics;
import yggdrasil.forseti.core.input.InputParser;

/** The cut lists of a live replay (test F1-06) and their check against the pre-registered reference ({@link LiveReference}): the
 *  engine's actual list read from its committed output journal, the oracle's actual list read from the oracle's own run record, and the
 *  comparison of both with the reference's list, cut by cut and partition by partition.
 *
 *  <ul><li>The engine's list ({@link #engine}): every cut id a committed progress record of the dumped journals names, as its
 *  {@code cutId} or in its {@code mergedCutIds}; a cut's boundary on an input partition is the {@code throughOffset} of the barrier
 *  references (stage-1 and ledger progress) and incident offsets (stage-2 progress) that name that cut, in recording offsets (the dump
 *  translates them). Two progress records that name different boundaries of one cut and partition, and a reject collector (partition 6
 *  of either ledger, which every cut waits for) that committed no progress of a cut of the list, are problems of the engine's side.</li>
 *  <li>The oracle's list ({@link #oracle}): the cuts its run record ({@code oracle-run.json}) says it evaluated, which must be the cuts the
 *  gate received from its stream and compared; a cut's boundary on a partition is its offset range {@code [from, to)}: through
 *  {@code to - 1}, count {@code to - from}.</li>
 *  <li>The check ({@link #check}): the reference's list, the engine's and the oracle's must be one list; every cut of a side must have
 *  the reference's through-offset and record count on every subscribed partition, a side's count being its through-offset less the
 *  through-offset of the cut before it in its own list.</li></ul>
 *
 *  <p>The negative controls of F1-06 remove one cut from one side's actual list, or from both ({@link #drop}), after the side's list is
 *  read and before the check: what the engine and the oracle computed is not changed. Each must fail with the removed cut reported
 *  missing from exactly the sides it was removed from ({@link #controlProblems}). */
public final class LiveCuts {
    private LiveCuts() {}

    public static final String ORACLE = "oracle", REFERENCE = "reference";

    /** The three controls of a replay on {@code engine} (its side is named after it): {@code drop-cut-<engine>}, {@code drop-cut-oracle},
     *  {@code drop-cut-both}. */
    public static List<String> controls(String engine) { return List.of("drop-cut-" + engine, "drop-cut-" + ORACLE, "drop-cut-both"); }

    /** The sides a control of a replay on {@code engine} removes its cut from. */
    public static List<String> sidesOf(String control, String engine) {
        if (control.equals("drop-cut-" + engine)) return List.of(engine);
        if (control.equals("drop-cut-" + ORACLE)) return List.of(ORACLE);
        if (control.equals("drop-cut-both")) return List.of(engine, ORACLE);
        throw new IllegalArgumentException("no live replay control " + control + " (" + controls(engine) + ")");
    }

    /** One side's actual list: its cut ids in order, each cut's through-offset per partition ({@code <topic>/<partition>}), its own
     *  record count per partition when the side states one (the oracle's ranges), and the problems found reading it. */
    public record Side(String name, List<Long> cutIds, Map<Long, Map<String, Long>> through, Map<Long, Map<String, Long>> counts, List<String> problems) {
        /** A side's count of {@code partition} at {@code cut}: its own when it states one, otherwise its through-offset less that of the
         *  cut before it in its own list ({@code -1} before the first). Null when the side has no boundary there. */
        Long count(long cut, String partition) {
            Map<String, Long> own = counts.get(cut);
            if (own != null && own.containsKey(partition)) return own.get(partition);
            Long t = through.getOrDefault(cut, Map.of()).get(partition);
            if (t == null) return null;
            int i = cutIds.indexOf(cut);
            long before = -1;
            if (i > 0) {
                Long b = through.getOrDefault(cutIds.get(i - 1), Map.of()).get(partition);
                if (b == null) return null;
                before = b;
            }
            return t - before;
        }
    }

    /** The reference's list as a side. */
    public static Side reference(JsonNode ref) {
        List<Long> ids = new ArrayList<>();
        Map<Long, Map<String, Long>> through = new LinkedHashMap<>(), counts = new LinkedHashMap<>();
        for (JsonNode c : ref.path("cuts")) {
            long k = c.path("cutId").asLong();
            ids.add(k);
            Map<String, Long> t = new TreeMap<>(), n = new TreeMap<>();
            c.path("partitions").fields().forEachRemaining(e -> { t.put(e.getKey(), e.getValue().path("through").asLong()); n.put(e.getKey(), e.getValue().path("count").asLong()); });
            through.put(k, t);
            counts.put(k, n);
        }
        List<Long> listed = new ArrayList<>();
        ref.path("cutIds").forEach(x -> listed.add(x.asLong()));
        List<String> problems = new ArrayList<>();
        if (!listed.equals(ids)) problems.add("the reference's cutIds " + listed + " are not its cuts " + ids);
        return new Side(REFERENCE, ids, through, counts, problems);
    }

    /** The engine's list, its side named {@code engine}, from the committed journals of the run directory {@code run}
     *  ({@code run/journals/<topic>/<partition>.jsonl}). */
    public static Side engine(String engine, Path run) throws IOException {
        Path journals = run.resolve("journals");
        TreeSet<Long> ids = new TreeSet<>();
        Map<Long, Map<String, Long>> through = new TreeMap<>();
        Map<String, Set<Long>> byWriter = new TreeMap<>();
        List<String> problems = new ArrayList<>();
        if (!Files.isDirectory(journals)) problems.add("no committed journal under the run directory");
        else {
            List<Path> files;
            try (Stream<Path> s = Files.walk(journals)) { files = s.filter(p -> p.getFileName().toString().endsWith(".jsonl")).sorted().toList(); }
            for (Path f : files) {
                String writer = journals.relativize(f).toString().replace('\\', '/').replaceAll("\\.jsonl$", "");
                try (BufferedReader in = Files.newBufferedReader(f, StandardCharsets.UTF_8)) {
                    for (String l; (l = in.readLine()) != null; ) {
                        if (l.isEmpty() || !l.contains("\"progress\"")) continue;
                        JsonNode v = RunFold.readLine(l).path("value");
                        if (!"progress".equals(v.path("type").asText())) continue;
                        Set<Long> named = byWriter.computeIfAbsent(writer, x -> new TreeSet<>());
                        long k = v.path("cutId").asLong();
                        named.add(k);
                        for (JsonNode m : v.path("mergedCutIds")) named.add(m.asLong());
                        for (JsonNode b : v.path("barrierRefs")) {
                            JsonNode o = b.path("origin");
                            boundary(through, problems, writer, b.path("cutId").asLong(), Json.text(o, "topic") + "/" + o.path("partition").asInt(), b.path("throughOffset").asLong());
                        }
                        for (JsonNode i : v.path("incidentOffsets"))
                            boundary(through, problems, writer, i.path("cutId").asLong(), InputParser.INCIDENTS + "/" + i.path("partition").asInt(), i.path("throughOffset").asLong());
                    }
                }
            }
        }
        for (Set<Long> s : byWriter.values()) ids.addAll(s);
        // every cut waits for both ledgers' reject collectors (CompletionReader#expected), whatever station it declares starved
        for (String rc : List.of(ReplayTopics.DISPOSITIONS1 + "/" + CompletionReader.REJECTS, ReplayTopics.DISPOSITIONS2 + "/" + CompletionReader.REJECTS))
            if (!byWriter.isEmpty() && !byWriter.containsKey(rc)) problems.add("the reject collector " + rc + " committed no progress");
        for (Map.Entry<String, Set<Long>> e : byWriter.entrySet()) {
            if (!e.getKey().endsWith("/" + CompletionReader.REJECTS)) continue;
            Set<Long> missing = new TreeSet<>(ids);
            missing.removeAll(e.getValue());
            if (!missing.isEmpty()) problems.add("the writer " + e.getKey() + " committed no progress of the cuts " + missing);
        }
        if (byWriter.isEmpty() && problems.isEmpty()) problems.add("the committed journal holds no progress record");
        return new Side(engine, new ArrayList<>(ids), through, Map.of(), problems);
    }

    private static void boundary(Map<Long, Map<String, Long>> through, List<String> problems, String writer, long cut, String partition, long offset) {
        Long before = through.computeIfAbsent(cut, x -> new TreeMap<>()).putIfAbsent(partition, offset);
        if (before != null && before != offset && problems.size() < 50)
            problems.add("cut " + cut + " " + partition + ": the writer " + writer + " names the boundary " + offset + ", another writer " + before);
    }

    /** The oracle's list from its run record {@code oracleRun} ({@code oracle-run.json}); {@code compared}: the cuts the gate received from
     *  the oracle's stream and compared, in order. */
    public static Side oracle(JsonNode oracleRun, List<Long> compared) {
        List<String> problems = new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        Map<Long, Map<String, Long>> through = new LinkedHashMap<>(), counts = new LinkedHashMap<>();
        if (oracleRun == null || !oracleRun.path("cuts").isArray()) {
            problems.add("no oracle run record");
            return new Side(ORACLE, ids, through, counts, problems);
        }
        oracleRun.path("cuts").forEach(x -> ids.add(x.asLong()));
        if (!ids.equals(compared)) problems.add("the oracle's run record lists the cuts " + ids + ", the gate compared " + compared);
        for (long k : ids) {
            JsonNode r = oracleRun.path("offsetRanges").path(Long.toString(k));
            if (!r.isObject()) { problems.add("cut " + k + ": the oracle's run record has no offset ranges"); continue; }
            Map<String, Long> t = new TreeMap<>(), n = new TreeMap<>();
            r.fields().forEachRemaining(e -> e.getValue().fields().forEachRemaining(p -> {
                long from = p.getValue().path(0).asLong(), to = p.getValue().path(1).asLong();
                t.put(e.getKey() + "/" + p.getKey(), to - 1);
                n.put(e.getKey() + "/" + p.getKey(), to - from);
            }));
            through.put(k, t);
            counts.put(k, n);
        }
        return new Side(ORACLE, ids, through, counts, problems);
    }

    /** {@code s} without cut {@code cut}: its id, boundaries and counts removed, nothing else. */
    public static Side drop(Side s, long cut) {
        List<Long> ids = new ArrayList<>(s.cutIds());
        ids.remove(Long.valueOf(cut));
        Map<Long, Map<String, Long>> t = new LinkedHashMap<>(s.through()), n = new LinkedHashMap<>(s.counts());
        t.remove(cut);
        n.remove(cut);
        return new Side(s.name(), ids, t, n, s.problems());
    }

    /** The cut that a control removes by default: the reference's middle cut, never its first or last (two cuts at least). */
    public static long defaultDrop(Side reference) {
        List<Long> ids = reference.cutIds();
        if (ids.size() < 3) throw new IllegalArgumentException("a live replay control needs three cuts at least, the reference has " + ids.size());
        return ids.get(ids.size() / 2);
    }

    /** The check of {@code engine} and {@code oracle} against {@code reference}: {@code lists} (the three lists), {@code listsEqual},
     *  {@code listProblems} ({@code {cutId, missingFrom}} for a reference cut a side lacks, {@code {cutId, extraIn}} for a cut the
     *  reference does not list, {@code {order}} for the same cuts in another order), {@code missingCutIds}, {@code boundaryProblems}
     *  ({@code {cutId, side, partition, kind, reference, actual}}, kind {@code through}, {@code count}, {@code missing} or
     *  {@code unexpected}), {@code boundariesChecked} and {@code sideProblems} (what reading a side found). */
    public static ObjectNode check(Side reference, Side engine, Side oracle) {
        ObjectNode r = Json.object();
        ObjectNode lists = r.putObject("lists");
        for (Side s : List.of(reference, engine, oracle)) { ArrayNode a = lists.putArray(s.name()); s.cutIds().forEach(a::add); }
        r.put("listsEqual", reference.cutIds().equals(engine.cutIds()) && reference.cutIds().equals(oracle.cutIds()));
        ArrayNode lp = r.putArray("listProblems");
        TreeSet<Long> missing = new TreeSet<>();
        for (long k : reference.cutIds()) {
            List<String> from = new ArrayList<>();
            for (Side s : List.of(engine, oracle)) if (!s.cutIds().contains(k)) from.add(s.name());
            if (!from.isEmpty()) {
                ObjectNode p = Json.putSafe(lp.addObject(), "cutId", k);
                ArrayNode a = p.putArray("missingFrom");
                from.forEach(a::add);
                missing.add(k);
            }
        }
        TreeSet<Long> extra = new TreeSet<>();
        for (Side s : List.of(engine, oracle)) for (long k : s.cutIds()) if (!reference.cutIds().contains(k)) extra.add(k);
        for (long k : extra) {
            ObjectNode p = Json.putSafe(lp.addObject(), "cutId", k);
            ArrayNode a = p.putArray("extraIn");
            for (Side s : List.of(engine, oracle)) if (s.cutIds().contains(k)) a.add(s.name());
        }
        for (Side s : List.of(engine, oracle)) {
            List<Long> common = new ArrayList<>(s.cutIds());
            common.retainAll(reference.cutIds());
            List<Long> want = new ArrayList<>(reference.cutIds());
            want.retainAll(s.cutIds());
            if (!common.equals(want)) lp.addObject().put("order", s.name() + " lists " + common + ", the reference " + want);
        }
        ArrayNode mi = r.putArray("missingCutIds");
        missing.forEach(mi::add);

        ArrayNode bp = r.putArray("boundaryProblems");
        long checked = 0;
        for (Side s : List.of(engine, oracle))
            for (long k : s.cutIds()) {
                Map<String, Long> want = reference.through().get(k);
                if (want == null) continue;
                Map<String, Long> have = s.through().getOrDefault(k, Map.of());
                for (Map.Entry<String, Long> e : want.entrySet()) {
                    String part = e.getKey();
                    checked++;
                    Long t = have.get(part), n = s.count(k, part), wantN = reference.count(k, part);
                    if (t == null) { boundary(bp, k, s.name(), part, "missing", e.getValue(), null); continue; }
                    if (!t.equals(e.getValue())) boundary(bp, k, s.name(), part, "through", e.getValue(), t);
                    if (n == null || !n.equals(wantN)) boundary(bp, k, s.name(), part, "count", wantN, n);
                }
                for (String part : have.keySet()) if (!want.containsKey(part)) boundary(bp, k, s.name(), part, "unexpected", null, have.get(part));
            }
        Json.putSafe(r, "boundariesChecked", checked);
        ArrayNode sp = r.putArray("sideProblems");
        for (Side s : List.of(reference, engine, oracle)) for (String p : s.problems()) sp.add(s.name() + ": " + p);
        return r;
    }

    private static void boundary(ArrayNode bp, long cut, String side, String partition, String kind, Long want, Long have) {
        ObjectNode p = Json.putSafe(bp.addObject(), "cutId", cut).put("side", side).put("partition", partition).put("kind", kind);
        if (want == null) p.putNull("reference"); else Json.putSafe(p, "reference", want);
        if (have == null) p.putNull("actual"); else Json.putSafe(p, "actual", have);
    }

    /** Whether {@code check} passed: one list on all three sides, every boundary and count the reference's, at least one boundary
     *  checked, and no problem reading a side. */
    public static boolean holds(ObjectNode check) {
        return check.path("listsEqual").asBoolean(false) && check.path("listProblems").isEmpty() && check.path("boundaryProblems").isEmpty()
            && check.path("boundariesChecked").asLong() > 0 && check.path("sideProblems").isEmpty();
    }

    /** Why the check of a control run that removed {@code cut} from {@code sides} is not the intended failure (empty when it is): the
     *  only list problem is that cut, missing from exactly those sides; every boundary problem is a count of the next reference cut on
     *  one of those sides (its records now count with it); no side problem. */
    public static List<String> controlProblems(ObjectNode check, Side reference, long cut, List<String> sides) {
        List<String> p = new ArrayList<>();
        JsonNode lp = check.path("listProblems");
        List<String> want = new ArrayList<>(sides);
        boolean found = false;
        for (JsonNode x : lp) {
            List<String> from = new ArrayList<>();
            x.path("missingFrom").forEach(s -> from.add(s.asText()));
            if (x.path("cutId").asLong() == cut && x.has("missingFrom") && from.equals(want)) found = true;
            else p.add("a list problem the control did not make: " + x);
        }
        if (!found) p.add("cut " + cut + " is not reported missing from " + want + " alone");
        if (!List.of(cut).equals(longs(check.path("missingCutIds")))) p.add("missingCutIds " + check.path("missingCutIds") + ", the control removed " + cut);
        int i = reference.cutIds().indexOf(cut);
        Long next = i >= 0 && i + 1 < reference.cutIds().size() ? reference.cutIds().get(i + 1) : null;
        for (JsonNode b : check.path("boundaryProblems"))
            if (next == null || b.path("cutId").asLong() != next || !"count".equals(b.path("kind").asText()) || !sides.contains(b.path("side").asText()))
                p.add("a boundary problem the control did not make: " + b);
        check.path("sideProblems").forEach(x -> p.add("a side problem: " + x.asText()));
        if (holds(check)) p.add("the check held: the removed cut went unnoticed");
        return p;
    }

    static List<Long> longs(JsonNode a) { List<Long> l = new ArrayList<>(); a.forEach(x -> l.add(x.asLong())); return l; }
}
