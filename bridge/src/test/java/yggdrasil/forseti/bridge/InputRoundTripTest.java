package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.bridge.SessionTableTest.*;
import static yggdrasil.forseti.bridge.Sp.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.eclipse.tahu.message.model.MetricDataType;
import org.junit.jupiter.api.Test;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.input.Inputs;

/** Every input record the bridge writes is one the readers accept: forseti's own InputParser (core) and the oracle's inputs.py, run on
 *  the same bytes. The records are those of every row of the session table plus messages with every member shape Muninn writes and the
 *  member-level shapes of values the contract cannot carry as themselves (C7), so each session kind, the birthless variant and each
 *  optional member field reach both readers. Per record the two readers agree on the payload digest and its rule (JCS, or raw bytes
 *  for a record holding a signed infinity), on which members are rejected (NaN and unsupported types: value null) and on which member
 *  values are infinite (the literal 1e400, spec reason {@code non-finite}). The Q-wire v1 missing members (value null, with or without
 *  {@code missingReason}) reach both readers too, so they also agree on the digest of a record that carries the new field, and on the
 *  {@code missingReason} each refused null member carries, with whether the contract lists it (owner decision 2026-12-17). */
class InputRoundTripTest {
    static final String PYTHON = System.getProperty("forseti.python", "python");

    static List<Records.Out> records() {
        List<Records.Out> l = new ArrayList<>();
        List<List<Frame>> runs = new ArrayList<>();
        rows().forEach(r -> {
            BridgeCore core = new BridgeCore(r.pins());
            for (Frame f : r.frames()) for (Emitted e : core.accept(f)) l.add(Records.encode(e, Records.Topics.DEFAULT));
        });
        long t = B1 + 2000;
        runs.add(List.of(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), device("DDATA", E, D, 2, t + 50, List.of(
            sample("VisitPresent", MetricDataType.Boolean, false, t, 0L, 192, t + 3),
            sample("Sim/Torque", MetricDataType.Float, 0.1f, t, 0x80000000L, 0, null),
            sample("UnitId", MetricDataType.String, "U-0001", null, 0L, 192, null),
            sample("Count", MetricDataType.Int64, 9007199254740991L, t, 0x40900000L, 500, t + 3),
            sample("Small", MetricDataType.Int32, -5, t, 0L, 192, t + 3),
            sample("Wide", MetricDataType.UInt64, new java.math.BigInteger("18446744073709551615"), t, 0L, 192, t + 3),
            sample("LastCheck", MetricDataType.DateTime, new Date(B1), t, 0L, 192, t + 3))),
            device("DDATA", E, D, 3, t + 1050, scan(null)),
            device("DDATA", E, D, 4, t + 2050, BridgeCoreTest.mixed(t + 2000))));
        // Q-wire v1 missing members (QWireMissingReasonTest): every reason, an unknown one, none, next to members with a value.
        runs.add(List.of(nbirth(E, 0, B1), dbirth(E, D, 1, B1 + 1000), QWireMissingReasonTest.ddataOf(2, QWireMissingReasonTest.T + 50, QWireMissingReasonTest.cases())));
        // Q-wire event v2 (QWireJoiningTest): the kind, the group and the member types reach both readers, which ignore them so far.
        BridgeCore joining = QWireJoiningTest.born(QWireJoiningTest.core());
        long seq = 2;
        for (String id : List.of("result-complete", "result-replayed", "opened", "unknown-record-kind"))
            for (Emitted e : joining.accept(QWireJoiningTest.data(seq++, QWireJoiningTest.message(id)))) l.add(Records.encode(e, Records.Topics.DEFAULT));
        for (List<Frame> run : runs) {
            BridgeCore core = new BridgeCore(Map.of());
            for (Frame f : run) for (Emitted e : core.accept(f)) l.add(Records.encode(e, Records.Topics.DEFAULT));
        }
        return l;
    }

    /** What a reader made of one record: digest, digest rule, rejected member metrics, metrics whose value is infinite. */
    static Map<String, Object> view(Records.Out r) {
        InputParser.Read read = InputParser.read(new Inputs.Origin(r.topic(), 0, 0), r.key(), r.value());
        assertFalse(read.rejected(), () -> r.topic() + " rejected (" + read.check() + "): " + Records.utf8(r.value()));
        Map<String, Object> v = new LinkedHashMap<>();
        v.put("digest", read.record().payloadDigest().sha256());
        v.put("rule", read.record().payloadDigest().rule());
        List<String> rejected = new ArrayList<>(), infinite = new ArrayList<>(), missing = new ArrayList<>();
        if (read.record().parsed() instanceof Inputs.ProcessMessage m) {
            for (Inputs.MemberRejection x : m.rejectedMembers()) {
                rejected.add(x.metric() + ":" + x.check());
                if (x.missingReason() != null) missing.add(x.metric() + ":" + x.missingReason() + ":" + x.missingReasonKnown());
            }
            for (Inputs.Member x : m.members()) if (x.value().isDouble() && Double.isInfinite(x.value().doubleValue())) infinite.add(x.metric());
        }
        v.put("rejected", rejected);
        v.put("infinite", infinite);
        v.put("missing", missing);
        return v;
    }

    @Test
    void theCoreInputParserAcceptsEveryRecordTheBridgeWrites() {
        TreeSet<String> kinds = new TreeSet<>();
        int messages = 0;
        boolean birthless = false, mixed = false, qWire = false;
        for (Records.Out r : records()) {
            if (r.topic().equals("ot.dead-letter")) continue;
            Map<String, Object> v = view(r);
            boolean infinity = Records.utf8(r.value()).contains("1e400");
            assertEquals(infinity ? "raw-bytes" : "jcs", v.get("rule"), Records.utf8(r.value()));
            InputParser.Read read = InputParser.read(new Inputs.Origin(r.topic(), 0, 0), r.key(), r.value());
            if (read.record().parsed() instanceof Inputs.ProcessMessage m) {
                assertEquals(r.key(), m.device());
                if (infinity) {
                    mixed = true;
                    assertEquals(List.of("NotANumber:value", "Blob:value"), v.get("rejected"));
                    assertEquals(List.of("Up", "Down"), v.get("infinite"));
                    assertEquals(List.of("Up", "Down", "Torque"), m.members().stream().map(Inputs.Member::metric).toList(), "the healthy members stay");
                } else if (Records.utf8(r.value()).contains("\"value\":null")) {
                    qWire = true;
                    assertEquals(List.of("ReadFailed:value", "ReadTimeout:value", "StatusAbsent:value", "ValueAbsent:value", "TypeMismatch:value",
                        "Unplugged:value", "NoReason:value"), v.get("rejected"));
                    assertEquals(List.of("Normal", "BadWithValue"), m.members().stream().map(Inputs.Member::metric).toList(), "the members with a value stay");
                    assertEquals(List.of("ReadFailed:read-failed:true", "ReadTimeout:read-timeout:true", "StatusAbsent:status-absent:true",
                        "ValueAbsent:value-absent:true", "TypeMismatch:type-mismatch:true", "Unplugged:sensor-unplugged:false"), v.get("missing"));
                } else {
                    assertEquals(List.of(), v.get("rejected"), Records.utf8(r.value()));
                    assertEquals(List.of(), v.get("missing"), Records.utf8(r.value()));
                }
                messages++;
            } else {
                Inputs.SessionEvent s = (Inputs.SessionEvent) read.record().parsed();
                assertEquals(r.key(), s.device());
                kinds.add(s.kind());
                birthless |= s.birthless();
            }
        }
        assertTrue(messages > 0);
        assertTrue(mixed, "the member-level shapes reached the parser");
        assertTrue(qWire, "the Q-wire v1 missing members reached the parser");
        assertTrue(birthless, "the birthless variant reached the parser");
        assertEquals(new TreeSet<>(List.of("seq-gap", "session-down", "session-up", "stale-death", "session-ambiguous", "definition-changed")), kinds);
    }

    @Test
    void theOracleReaderAcceptsTheSameBytesWithTheSameView() throws Exception {
        Path dir = Files.createDirectories(Path.of("target", "bridge-roundtrip"));
        Path in = dir.resolve("records.jsonl"), script = dir.resolve("read_records.py");
        ObjectMapper json = new ObjectMapper();
        List<Map<String, Object>> expected = new ArrayList<>();
        StringBuilder lines = new StringBuilder();
        for (Records.Out r : records()) {
            if (r.topic().equals("ot.dead-letter")) continue;
            lines.append(json.writeValueAsString(Map.of("topic", r.topic(), "value", Base64.getEncoder().encodeToString(r.value())))).append('\n');
            expected.add(view(r));
        }
        Files.writeString(in, lines.toString(), StandardCharsets.UTF_8);
        Files.writeString(script, String.join("\n",
            "import base64, json, math, sys",
            "from forseti_oracle import inputs",
            "out = []",
            "with open(sys.argv[1], encoding='utf-8') as f:",
            "    for line in f:",
            "        r = json.loads(line)",
            "        x = inputs.read(r['topic'], base64.b64decode(r['value']))",
            "        rejected, infinite, missing = [], [], []",
            "        if not x.rejected and r['topic'] == 'ot.messages':",
            "            rejected = [m + ':' + c for m, c, _ in x.parsed.rejected_members]",
            "            missing = [m + ':' + w + ':' + str(w in inputs.Q_WIRE_MISSING_REASONS).lower() for m, _, w in x.parsed.rejected_members if w is not None]",
            "            infinite = [m.metric for m in x.parsed.members if isinstance(m.value, float) and math.isinf(m.value)]",
            "        out.append({'rejectedRecord': x.rejected, 'digest': x.payload_digest, 'rule': x.digest_rule, 'rejected': rejected, 'infinite': infinite, 'missing': missing})",
            "json.dump(out, sys.stdout)", ""), StandardCharsets.UTF_8);
        Process p = new ProcessBuilder(PYTHON, "-I", script.toString(), in.toString()).start();
        byte[] stdout = p.getInputStream().readAllBytes();
        String stderr = new String(p.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(p.waitFor(120, TimeUnit.SECONDS));
        assertEquals(0, p.exitValue(), stderr);
        JsonNode out = json.readTree(stdout);
        assertEquals(expected.size(), out.size());
        for (int i = 0; i < out.size(); i++) {
            JsonNode o = out.get(i);
            assertFalse(o.get("rejectedRecord").booleanValue(), "oracle refused record " + i + ": " + o);
            Map<String, Object> got = new LinkedHashMap<>();
            got.put("digest", o.get("digest").textValue());
            got.put("rule", o.get("rule").textValue());
            got.put("rejected", json.convertValue(o.get("rejected"), List.class));
            got.put("infinite", json.convertValue(o.get("infinite"), List.class));
            got.put("missing", json.convertValue(o.get("missing"), List.class));
            assertEquals(expected.get(i), got, "record " + i);
        }
    }
}
