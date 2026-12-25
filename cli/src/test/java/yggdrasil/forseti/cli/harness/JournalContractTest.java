package yggdrasil.forseti.cli.harness;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.replay.ReplayTopics;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

/** The ODCS contract of the journals against rows the core writes, and rows that break it. The runs of every scenario are checked by the
 *  Flink gate ({@code FL-LINEAGE}); here one committed recording with incidents. */
class JournalContractTest {
    static final JournalContract CONTRACT = JournalContract.builtIn();
    static final String WR = "forseti.work-records";
    @TempDir Path tmp;

    Path run() throws Exception {
        Path state = Files.createDirectories(tmp.resolve("state")), out = tmp.resolve("out");
        ReferenceEngineTest.register(state, 1, ReferenceEngineTest.REGISTRY, null);
        ReferenceEngine.run(ReferenceEngineTest.options(ReferenceEngineTest.SMOKE.resolveSibling("smoke-incident"), ReferenceEngineTest.REGISTRY, state, 1, out));
        return out;
    }

    @Test void theContractDescribesEveryOutputTopicAndItsDigestIsThatOfTheFile() throws Exception {
        for (String t : ReplayTopics.OUTPUTS) assertTrue(CONTRACT.describes(t), t);
        assertFalse(CONTRACT.describes("forseti.lineage"));
        assertEquals(Canonical.digestOf(Files.readAllBytes(Path.of("..", "schemas", JournalContract.FILE))), CONTRACT.sha256());
        assertEquals("1.1.0", CONTRACT.version());
    }

    @Test void theRowsOfARunKeepTheContractAndAChangedRowDoesNot() throws Exception {
        Path out = run();
        assertEquals(List.of(), CONTRACT.problems(out, 10));

        Path file = out.resolve("journals").resolve(WR).resolve("0.jsonl");
        List<String> lines = Files.readAllLines(file);
        ObjectNode row = null;
        for (String l : lines) {
            ObjectNode n = (ObjectNode) Json.read(l.getBytes(StandardCharsets.UTF_8));
            if (n.at("/value/body/members").size() > 0) row = n;
        }
        assertNotNull(row, "a work record with members");
        assertEquals(List.of(), CONTRACT.problems(WR, row));
        broken(row, "value.body.status is not a value", n -> body(n).put("status", "done"));
        broken(row, "value.body.unitId is absent", n -> body(n).remove("unitId"));
        broken(row, "value.body.unitId is null", n -> body(n).putNull("unitId"));
        broken(row, "value.body.unitId is not of type string", n -> body(n).put("unitId", 7));
        broken(row, "value.body.quality is not in the contract", n -> body(n).put("quality", "good"));
        broken(row, "value.body.interval.leave is absent", n -> ((ObjectNode) body(n).get("interval")).remove("leave"));
        broken(row, "value.body.members[0].count is below 0", n -> ((ObjectNode) body(n).get("members").get(0)).put("count", -1));
        broken(row, "value.bodyDigest does not match", n -> ((ObjectNode) n.get("value")).put("bodyDigest", "abc"));
        broken(row, "value.envelope.pins.rules.attribution.version is absent", n -> ((ObjectNode) n.at("/value/envelope/pins/rules/attribution")).remove("version"));
        ObjectNode open = row.deepCopy();
        ((ObjectNode) body(open).get("interval")).putNull("leave");
        assertEquals(List.of(), CONTRACT.problems(WR, open), "an open visit has a null leave");
        assertFalse(CONTRACT.problems("forseti.lineage", row).isEmpty());

        // the file check names the line
        body(row).put("status", "done");
        Files.writeString(file, String.join("\n", lines) + "\n" + row + "\n");
        List<String> found = CONTRACT.problems(out, 10);
        assertEquals(1, found.size(), found.toString());
        assertTrue(found.get(0).startsWith(WR + "/0.jsonl:" + (lines.size() + 1) + " value.body.status"), found.get(0));
    }

    static ObjectNode body(JsonNode line) { return (ObjectNode) line.at("/value/body"); }

    static void broken(ObjectNode row, String problem, Consumer<ObjectNode> change) {
        ObjectNode n = row.deepCopy();
        change.accept(n);
        List<String> p = CONTRACT.problems(WR, n);
        assertEquals(1, p.size(), problem + ": " + p);
        assertTrue(p.get(0).startsWith(problem), p.get(0));
    }
}
