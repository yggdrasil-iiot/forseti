package yggdrasil.forseti.engine.flink.gate;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.harness.CutLog;
import yggdrasil.forseti.cli.harness.JournalContract;
import yggdrasil.forseti.cli.replay.OffsetMap;
import yggdrasil.forseti.cli.replay.ReplayTopics;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

/** {@code FL-LINEAGE} on hand-made events and journals, and the offset ranges of a run's events. */
class FlinkLineageTest {
  static final String RUN = "11111111-1111-1111-1111-111111111111", LEDGER = "forseti.dispositions-stage2";
  @TempDir Path tmp;

  static String event(String runId, String type, ObjectNode... outputs) {
    ObjectNode e = Json.object().put("eventType", type);
    e.putObject("run").put("runId", runId);
    var out = e.putArray("outputs");
    for (ObjectNode o : outputs) out.add(o);
    return e.toString();
  }

  /** A run directory with one disposition record and no other record, and its COMPLETE event. */
  Path run(UnaryOperator<String> complete, String... before) throws Exception {
    Path work = Files.createTempDirectory(tmp, "work"), run = Files.createDirectories(work.resolve("run"));
    Files.writeString(run.resolve("run.json"), "{\"runId\":\"" + RUN + "\"}");
    JournalContract c = JournalContract.builtIn();
    ObjectNode[] outputs = ReplayTopics.OUTPUTS.stream().map(t -> {
      try {
        ObjectNode d = Json.object().put("namespace", "kafka://localhost:9092").put("name", "p." + t), f = d.putObject("outputFacets"),
            files = f.putObject("forseti_journal").putObject("files");
        f.putObject("forseti_contract").put("id", c.id()).put("version", c.version()).put("sha256", c.sha256()).put("topic", t);
        if (!t.equals(LEDGER)) return d;   // a topic without a record: the dump makes no file, as for the quarantine of most runs
        Path dir = Files.createDirectories(run.resolve("journals").resolve(t));
        String text = "{\"headers\":{\"forseti-generation\":\"1\"},\"key\":{\"generation\":1,\"inputOffset\":0,\"inputPartition\":0,\"inputTopic\":\"quality.incidents\","
            + "\"part\":\"event\"},\"value\":{\"body\":{\"disposition\":\"rejected\",\"identity\":null,\"inputKind\":\"incident\",\"payloadDigest\":\"" + "ab".repeat(32)
            + "\",\"reason\":\"schema-invalid\",\"refs\":{\"check\":\"json\"}},\"revision\":1}}\n";
        Files.writeString(dir.resolve("0.jsonl"), text);
        files.put("0.jsonl", Canonical.digestOf(text.getBytes()));
        return d;
      } catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
    }).toArray(ObjectNode[]::new);
    String last = complete.apply(event(RUN, "COMPLETE", outputs));
    Files.writeString(work.resolve(FlinkRun.LINEAGE), String.join("\n", before) + "\n" + last + (last.isEmpty() ? "" : "\n"));
    return run;
  }

  static void one(String problem, List<String> found) {
    assertEquals(1, found.size(), problem + ": " + found);
    assertTrue(found.get(0).contains(problem), found.get(0));
  }

  @Test void aRunReportsStartAndCompleteAndAnAbandonedAttemptStartAndFail() throws Exception {
    String start = event(RUN, "START"), other = "22222222-2222-2222-2222-222222222222";
    assertEquals(List.of(), FlinkGate.lineage(run(x -> x, start)));
    assertEquals(List.of(), FlinkGate.lineage(run(x -> x, event(other, "START"), event(other, "FAIL"), start)));
    one("events [START], expected [START, FAIL]", FlinkGate.lineage(run(x -> x, event(other, "START"), start)));
    assertTrue(FlinkGate.lineage(run(x -> "", start)).contains("no COMPLETE of run " + RUN));
    Path none = run(x -> x, start);
    Files.delete(none.resolveSibling(FlinkRun.LINEAGE));
    one("no lineage.jsonl", FlinkGate.lineage(none));
  }

  @Test void completeNamesTheFilesAndTheContractAndTheRecordsKeepIt() throws Exception {
    String start = event(RUN, "START"), sha = JournalContract.builtIn().sha256();
    assertEquals(ReplayTopics.OUTPUTS.size(), FlinkGate.lineage(run(x -> x.replace(sha, "0".repeat(64)), start)).size());
    one("the outputs are", FlinkGate.lineage(run(x -> {
      ObjectNode e = (ObjectNode) Json.read(x.getBytes());
      ((com.fasterxml.jackson.databind.node.ArrayNode) e.get("outputs")).remove(0);
      return e.toString();
    }, start)));
    one("the output is", FlinkGate.lineage(run(x -> x.replace("p.forseti.samples", "elsewhere"), start)));

    Path changed = run(x -> x, start), file = changed.resolve("journals").resolve(LEDGER).resolve("0.jsonl");
    Files.writeString(file, Files.readString(file).replace("schema-invalid", "bad-schema"));
    List<String> found = FlinkGate.lineage(changed);
    assertEquals(2, found.size(), found.toString());
    assertTrue(found.get(0).contains("the event names the files"), found.get(0));
    assertTrue(found.get(1).contains("value.body.reason is not a value the contract lists"), found.get(1));
  }

  @Test void theRangesOfARunAreOffsetsOfItsOwnTopics() {
    OffsetMap m = new OffsetMap();
    m.put("t", 0, 0, 0); m.put("t", 0, 1, 1); m.put("t", 0, 2, 4);   // a barrier and a marker at 2 and 3
    m.declare("t", 1);
    Map<Integer, CutLog.Range> ps = new TreeMap<>(Map.of(0, new CutLog.Range(0, 3), 1, new CutLog.Range(0, 0)));
    assertEquals(Map.of("t", Map.of(0, new CutLog.Range(0, 5), 1, new CutLog.Range(0, 0))), FlinkRun.brokerRanges(Map.of("t", ps), m));
  }
}
