package yggdrasil.forseti.engine.flink.job;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;
import yggdrasil.forseti.core.journal.Progress;

/** Stage 2 applies a station's cut only when the heads of its two evidence queues announce the same cut with the same merged cuts
 *  ({@link Stage2Stations#requireAgreement}); the torn publication of control theta (a cut announced on one journal only, then merged
 *  into the next) fails the job. */
class Stage2AgreementTest {
  static Progress.Stage1 progress(long cutId, List<Long> merged) {
    return new Progress.Stage1(1, "site-019:line2:station3", cutId, 0, 1_000L * cutId, null, List.of(), 0, null, merged, null);
  }

  @Test void equalHeadsAgree() {
    assertDoesNotThrow(() -> Stage2Stations.requireAgreement("s", progress(50, List.of()), progress(50, List.of())));
    assertDoesNotThrow(() -> Stage2Stations.requireAgreement("s", progress(51, List.of(50L)), progress(51, List.of(50L))));
  }

  @Test void aCutOnOneJournalOnlyThenMergedFails() {
    IllegalStateException e = assertThrows(IllegalStateException.class,
        () -> Stage2Stations.requireAgreement("site-019:line2:station3", progress(50, List.of()), progress(51, List.of(50L))));
    assertEquals("site-019:line2:station3: the evidence topics disagree on cut 50/51 merged []/[50]", e.getMessage());
  }

  @Test void theSameCutWithOtherMergedCutsFails() {
    assertThrows(IllegalStateException.class, () -> Stage2Stations.requireAgreement("s", progress(51, List.of()), progress(51, List.of(50L))));
  }

  /** The CI self-test of control theta's retry: stage 2 refuses agreeing heads too, naming the self-test; without it they agree. */
  @Test void theSelfTestRefusesAgreeingHeads() {
    IllegalStateException e = assertThrows(IllegalStateException.class,
        () -> Stage2Stations.requireAgreement("s", progress(50, List.of()), progress(50, List.of()), true));
    assertEquals("s: self-test refusal (selftestRefusal) at cut 50/50", e.getMessage());
    assertDoesNotThrow(() -> Stage2Stations.requireAgreement("s", progress(50, List.of()), progress(50, List.of()), false));
  }

  /** The record a refusing subtask leaves in the job evidence before the job fails (control theta's retry signal). */
  @Test void theRefusalRecordNamesTheStationAndBothHeads() {
    var n = Stage2Stations.refusal("site-019:line2:station3", 1, 0, "l0-a0", progress(50, List.of()), progress(51, List.of(50L)), "m");
    assertEquals("{\"operator\":\"stage2-stations\",\"station\":\"site-019:line2:station3\",\"subtask\":1,\"launch\":0,\"incarnation\":\"l0-a0\","
        + "\"cutIds\":[50,51],\"mergedCutIds\":[[],[50]],\"message\":\"m\"}", n.toString());
  }
}
