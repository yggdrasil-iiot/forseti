package yggdrasil.forseti.cli.harness;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.replay.ReplayTopics;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.generation.Generation;
import yggdrasil.forseti.core.journal.Pins;

/** The events of an engine run on Kafka: its inputs and outputs are topics of its broker, and every output topic is named, also one that
 *  no record was written to (the dump makes no file of it). */
class EngineLineageTest {
    @TempDir Path tmp;

    static JsonNode pin(String id) { return Json.object().put("id", id).put("version", "1.0.0").put("sha256", "ab".repeat(32)); }

    @Test void everyOutputTopicIsNamedWithItsContractAlsoAnEmptyOne() throws Exception {
        // the pins and the generation of a real run, moved to an engine's events
        Path state = Files.createDirectories(tmp.resolve("state")), core = tmp.resolve("core"), first = tmp.resolve("core.jsonl"), file = tmp.resolve("lineage.jsonl");
        ReferenceEngineTest.register(state, 1, ReferenceEngineTest.REGISTRY, null);
        ReferenceEngine.run(ReferenceEngineTest.options(ReferenceEngineTest.SMOKE, ReferenceEngineTest.REGISTRY, state, 1, core), new Lineage(first, "kafka://h:1", null, Clock.systemUTC()) {
            @Override public void start(Generation g, String row, String scope, Pins pins, Map<String, List<Integer>> subscribed) {
                super.start(g, row, scope, pins, subscribed);
                Lineage engine = Lineage.onKafka(file, "localhost:9092", "p.", Clock.systemUTC());
                engine.start(g, row, scope, pins, subscribed);
                Path out = tmp.resolve("out");
                try {
                    Files.createDirectories(out.resolve("journals/forseti.samples"));
                    Files.writeString(out.resolve("journals/forseti.samples/0.jsonl"), "x\n");
                } catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
                engine.complete(out, "ab".repeat(32), new TreeMap<>(Map.of("ot.messages", Map.of(0, new CutLog.Range(0, 9)))));
            }
        });
        List<JsonNode> e = LineageTest.events(file);
        assertEquals(List.of("START", "COMPLETE"), e.stream().map(x -> x.get("eventType").asText()).toList());
        Map<String, JsonNode> outs = LineageTest.datasets(e.get(1), "outputs"), in = LineageTest.datasets(e.get(1), "inputs");
        assertEquals(ReplayTopics.OUTPUTS.stream().map(t -> "kafka://localhost:9092 p." + t).sorted().toList(), List.copyOf(outs.keySet()));
        assertEquals(TextNode.valueOf(Canonical.digestOf("x\n".getBytes())), outs.get("kafka://localhost:9092 p.forseti.samples").at("/outputFacets/forseti_journal/files/0.jsonl"));
        JsonNode empty = outs.get("kafka://localhost:9092 p.forseti.quarantine");
        assertTrue(empty.at("/outputFacets/forseti_journal/files").isObject() && empty.at("/outputFacets/forseti_journal/files").isEmpty());
        assertEquals("forseti.quarantine", empty.at("/outputFacets/forseti_contract/topic").asText());
        assertEquals("[0,9]", in.get("kafka://localhost:9092 p.ot.messages").at("/inputFacets/forseti_offsets/ranges/0").toString());
    }
}
