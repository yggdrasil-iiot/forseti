package yggdrasil.forseti.engine.flink.job;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.generation.GenerationCli;
import yggdrasil.forseti.cli.recording.Recording;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.cli.generation.FileGenerationStore;
import yggdrasil.forseti.core.generation.Generation;

/** Both jobs refuse, before they build a source, the raw partitions {1,2,4,5} of the smoke recording: four subtasks cannot read them one
 *  each, and the idle one would hold the watermark at its start value (docs/ENGINE-ASSUMPTIONS.md, F1 and F2). The committed live
 *  recordings' partitions are accepted. */
class JobSettingsLayoutTest {
  static final Path ROOT = Path.of("..").toAbsolutePath().normalize();

  @TempDir Path tmp;

  @Test void theSmokeRecordingIsRefusedByBothJobs() throws Exception {
    Path registry = ROOT.resolve("fixtures/registry"), keys = ROOT.resolve("fixtures/trusted-keys.jsonl"), dir = ROOT.resolve("fixtures/recordings/smoke");
    for (int stage : new int[] {1, 2}) {
      IllegalStateException e = assertThrows(IllegalStateException.class, () -> settings(stage, dir, registry, keys), "stage " + stage);
      assertTrue(e.getMessage().startsWith("source-split-layout: ot.messages partitions [1, 2, 4, 5]"), e.getMessage());
      assertTrue(e.getMessage().contains("1 and 5 have the same remainder modulo 4"), e.getMessage());
    }
  }

  @Test void theLiveRecordingsAreAccepted() throws Exception {
    Path registry = ROOT.resolve("fixtures/live/registry"), keys = ROOT.resolve("fixtures/live/trusted-keys.jsonl");
    for (String name : new String[] {"baseline-dedicated", "baseline-shared", "plc-stamped"})
      for (int stage : new int[] {1, 2}) assertEquals(stage, settings(stage, ROOT.resolve("fixtures/live-recordings").resolve(name).resolve("recording"), registry, keys).stage(), name);
  }

  private JobSettings settings(int stage, Path dir, Path registry, Path keys) throws Exception {
    Recording rec = Recording.open(dir);
    JsonNode rule = rec.manifest().path("rule");
    Path mappings = registry.resolve("mappings"), state = tmp.resolve("state-" + System.nanoTime());
    String stream = rule.path("stream").asText();
    JsonNode statement = Json.read(Base64.getDecoder().decode(Json.read(mappings.resolve("head-attestations/" + stream + ".dsse.json")).get("payload").asText()));
    Clock clock = Clock.fixed(Instant.parse(statement.path("predicate").path("signedAt").asText()).plusSeconds(60), ZoneOffset.UTC);
    ByteArrayOutputStream o = new ByteArrayOutputStream();
    PrintStream out = new PrintStream(o, true, StandardCharsets.UTF_8);
    int exit = GenerationCli.run(new String[] {"new", "--state", state.toString(), "--mappings", mappings.toString(), "--trusted-keys", keys.toString(), "--stream", stream,
        "--rule", rule.path("attributionRuleId").asText() + "@" + rule.path("attributionRuleVersion").asText(), "--recording", dir.toString()}, out, out, clock);
    assertEquals(0, exit, o.toString(StandardCharsets.UTF_8));
    Generation g;
    try (FileGenerationStore store = new FileGenerationStore(state)) { g = store.registered(1).orElseThrow().row(); }
    ObjectNode spec = Json.object().put("stage", stage).put("bootstrap", "localhost:1").put("prefix", "t.");
    Json.putSafe(spec, "generation", g.generation());
    spec.put("mappings", mappings.toString());
    spec.set("definitions", rec.manifest().path("definitions"));
    spec.set("routing", rec.routing().node());
    spec.putObject("evidenceRanges");
    spec.put("runId", "layout-test").put("artifactSha256", "unpacked").put("evidenceDir", tmp.resolve("evidence").toString());
    spec.putNull("negativeControl");
    Json.putSafe(spec, "transactionTimeoutMs", 60_000);
    return JobSettings.build(spec, g, Json.object());
  }
}
