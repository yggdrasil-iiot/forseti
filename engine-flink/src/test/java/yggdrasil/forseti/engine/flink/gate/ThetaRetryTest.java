package yggdrasil.forseti.engine.flink.gate;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import yggdrasil.forseti.cli.replay.ReplayEngine;
import yggdrasil.forseti.cli.replay.Restarts;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.engine.flink.job.Stage2Stations;

/** Control theta's retry of one injection (owner decision 2026-12-17, {@link FlinkRun#attempts}): an attempt whose stage-2 job stopped
 *  on its own on the agreement refusal (the engine failed closed before the gate observed anything) is recorded invalid and the same
 *  injection runs again on the next generation, up to {@link Restarts#ATTEMPTS}; any other failure, and the refusal outside theta,
 *  ends the run as before. */
class ThetaRetryTest {
  @TempDir Path work;

  static final String REFUSAL = "site-019:line2:station3: the evidence topics disagree on cut 50/51 merged []/[50]";

  static Restarts.Restart restart() {
    List<ReplayEngine.Registered> l = new ArrayList<>();
    for (int i = 0; i < Restarts.ATTEMPTS; i++) l.add(new ReplayEngine.Registered(null, 8 + i, "rules", "row", "scope", "online"));
    return new Restarts.Restart(Restarts.Kind.I22_IV, l);
  }

  static final ReplayEngine.Run OK = new ReplayEngine.Run(null, null, 0, 0, null, null, null);

  /** What an attempt leaves when stage 2 refused: the refusal record in the job evidence, the dumped run, and the failure. */
  ReplayEngine.Failed refused(String cluster) throws Exception {
    Path ev = work.resolve("flink").resolve("evidence");
    Files.createDirectories(ev);
    ObjectNode n = Json.object().put("operator", "stage2-stations").put("station", "site-019:line2:station3").put("message", REFUSAL);
    Json.write(ev.resolve(Stage2Stations.REFUSAL_EVIDENCE + "1-l0.json"), n);
    Files.createDirectories(work.resolve("run"));
    Files.writeString(work.resolve("run").resolve("cuts.json"), "{}");
    return failed(cluster, "JobManager exited \n--- jobmanager.log\n... Shutting ApplicationEntryPoint down with application status FAILED.");
  }

  ReplayEngine.Failed failed(String cluster, String message) {
    return new ReplayEngine.Failed(new FlinkCluster.Exited(cluster, message), work.resolve("run"), 8, "rules");
  }

  @Test void anAgreementRefusalThenAValidAttemptRunsAgainAndRecordsTheInvalidOne() throws Exception {
    List<Integer> calls = new ArrayList<>();
    List<Long> generations = new ArrayList<>();
    List<Integer> invalidSeen = new ArrayList<>();
    ReplayEngine.Run r = FlinkRun.attempts(restart(), true, work, (gen, no, invalid) -> {
      calls.add(no);
      generations.add(gen.generation());
      invalidSeen.add(invalid.size());
      if (no == 1) throw refused("stage2");
      return OK;
    });
    assertSame(OK, r);
    assertEquals(List.of(1, 2), calls);
    assertEquals(List.of(8L, 9L), generations, "the same injection again, on the next registered generation");
    assertEquals(List.of(0, 1), invalidSeen, "the valid attempt's manifest carries the invalid one");
    JsonNode a = Json.read(work.resolve("attempt-1.json"));
    assertFalse(a.path("valid").asBoolean(true));
    assertEquals(FlinkRun.THETA_REFUSAL + REFUSAL, a.path("reason").asText());
    assertTrue(a.path("crash").asText().startsWith("yggdrasil.forseti.engine.flink.gate.FlinkCluster$Exited: stage2: JobManager exited"), a.path("crash").asText());
    assertEquals("site-019:line2:station3", a.path("refusal").path("station").asText());
    assertEquals("flink-attempt-1", a.path("logs").asText());
    assertEquals("run-attempt-1", a.path("dump").asText());
    assertTrue(Files.isRegularFile(work.resolve("flink-attempt-1").resolve("evidence").resolve(Stage2Stations.REFUSAL_EVIDENCE + "1-l0.json")));
    assertTrue(Files.isRegularFile(work.resolve("run-attempt-1").resolve("cuts.json")));
  }

  @Test void theBoundExhaustedIsAnErrorNamingEveryAttempt() throws Exception {
    List<Integer> calls = new ArrayList<>();
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> FlinkRun.attempts(restart(), true, work, (gen, no, invalid) -> {
      calls.add(no);
      throw refused("stage2");
    }));
    assertEquals(List.of(1, 2, 3), calls);
    assertTrue(e.getMessage().startsWith("error: injection 22(iv): 3 invalid attempts, never a pass (plan D8): attempt 1: " + FlinkRun.THETA_REFUSAL + REFUSAL
        + "; attempt 2: " + FlinkRun.THETA_REFUSAL + REFUSAL + "; attempt 3: " + FlinkRun.THETA_REFUSAL + REFUSAL + "; records ["), e.getMessage());
    for (int i = 1; i <= 3; i++) assertTrue(Files.isRegularFile(work.resolve("attempt-" + i + ".json")));
  }

  @Test void anyOtherCrashIsNotRetried() throws Exception {
    // a stage-2 JobManager exit without the refusal record, even with the refusal's words in its message
    List<Integer> calls = new ArrayList<>();
    ReplayEngine.Failed other = failed("stage2", "JobManager exited java.lang.IllegalStateException: " + REFUSAL);
    ReplayEngine.Failed e = assertThrows(ReplayEngine.Failed.class, () -> FlinkRun.attempts(restart(), true, work, (gen, no, invalid) -> { calls.add(no); throw other; }));
    assertSame(other, e);
    assertEquals(List.of(1), calls);
    assertFalse(Files.exists(work.resolve("attempt-1.json")));

    // another IllegalStateException
    calls.clear();
    IllegalStateException ise = new IllegalStateException("stage2: not RUNNING within PT2M");
    assertSame(ise, assertThrows(IllegalStateException.class, () -> FlinkRun.attempts(restart(), true, work, (gen, no, invalid) -> { calls.add(no); throw ise; })));
    assertEquals(List.of(1), calls);
  }

  @Test void aRefusalRecordWithAStage1ExitIsNotRetried() throws Exception {
    List<Integer> calls = new ArrayList<>();
    assertThrows(ReplayEngine.Failed.class, () -> FlinkRun.attempts(restart(), true, work, (gen, no, invalid) -> { calls.add(no); throw refused("stage1"); }));
    assertEquals(List.of(1), calls);
  }

  @Test void outsideThetaTheRefusalStillEndsTheRun() throws Exception {
    List<Integer> calls = new ArrayList<>();
    assertThrows(ReplayEngine.Failed.class, () -> FlinkRun.attempts(restart(), false, work, (gen, no, invalid) -> { calls.add(no); throw refused("stage2"); }));
    assertEquals(List.of(1), calls);
    assertFalse(Files.exists(work.resolve("attempt-1.json")));
  }

  /** The self-test switch (CI's check of the retry on a real cluster) applies to the named run's first attempt under theta only. */
  @Test void theSelfTestRefusalAppliesOnlyToTheNamedRunsFirstThetaAttempt() {
    String run = "stage2-early@restart-21", theta = yggdrasil.forseti.cli.harness.Controls.NON_TRANSACTIONAL_OUTPUT;
    assertTrue(FlinkRun.selftestRefusal(run, run, theta, 1));
    assertFalse(FlinkRun.selftestRefusal(run, run, theta, 2));
    assertFalse(FlinkRun.selftestRefusal(run, "stage2-early@restart-22i", theta, 1));
    assertFalse(FlinkRun.selftestRefusal(run, run, null, 1));
    assertFalse(FlinkRun.selftestRefusal(null, run, theta, 1));
  }

  /** scripts/check-theta-selftest.py on the reasons the adapter records: after the self-test's own refusal an attempt may miss the kill
   *  window or be refused for real, and for nothing else. */
  @Test void theSelfTestCheckAllowsOnlyWhatCanHappenOnItsOwn() throws Exception {
    String selftest = FlinkRun.THETA_REFUSAL + "site-019:line2:station3: self-test refusal (selftestRefusal) at cut 0/0", real = FlinkRun.THETA_REFUSAL + REFUSAL;
    String missed = "theta: a checkpoint completed between batch 50 and the kill (before 28, on disk 29)";
    assertTrue(check(0, 2, selftest).contains("attempt 2 valid"));
    assertTrue(check(0, 3, selftest, missed).contains("attempt 2 invalid (a checkpoint completed before the kill), attempt 3 valid"));
    assertTrue(check(0, 3, selftest, real).contains("attempt 2 invalid (a real refusal), attempt 3 valid"));
    check(1, 2, real);                                  // the self-test never ran
    check(1, 2, missed);
    check(1, 3, selftest, selftest);                    // it must apply to the first attempt only
    check(1, 3, selftest, real + "; and more");
    check(1, 3, selftest, "stage2: not RUNNING within PT2M");
    check(1, 2, selftest, real);                        // the valid attempt is not the next one
  }

  /** Runs the check on a report whose run has these invalid attempts and then the valid one; returns what it prints. */
  String check(int exit, int valid, String... invalid) throws Exception {
    ObjectNode report = Json.object(), x = report.putObject("control").putArray("thetaFindings").addObject();
    x.put("run", "stage2-early@restart-21").put("attempt", valid).put("findings", "J-PROGRESS-ORDER 58");
    for (int i = 0; i < invalid.length; i++) x.withArray("invalidAttempts").addObject().put("attempt", i + 1).put("reason", invalid[i]);
    Path f = work.resolve("report.json"), root = Path.of("").toAbsolutePath();
    Json.write(f, report);
    if (!Files.isDirectory(root.resolve("scripts"))) root = root.getParent();
    Process p = new ProcessBuilder(System.getProperty("forseti.python", "python"), "-I", root.resolve("scripts/check-theta-selftest.py").toString(), f.toString(),
        "stage2-early@restart-21").redirectErrorStream(true).start();
    String text = new String(p.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
    assertEquals(exit, p.waitFor(), text);
    return text;
  }
}
