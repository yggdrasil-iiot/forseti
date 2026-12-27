package yggdrasil.forseti.core.segment;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

class SegmentsReadTest {
    /** Two days of one device scanned every 10 s: every key names its sample, and all keys differ in a few digits only. A parser that keeps
     *  the field names it has read refuses these after some thousand ("Spill-over slots in symbol table"). A Sparkplug seq wraps at 256,
     *  and such keys were never seen to do that; whether a set of keys does must not decide whether a state can be read. */
    @Test void manySimilarSampleKeysReadBack() {
        for (int i = 0; i < 17_280; i++) {
            long t = 1794183000050L + i * 10_000L;
            ObjectNode id = Json.object().put("edge", "edge-line2").put("device", "synthetic-site:line2:station2").put("birthPublishTs", 1794182400000L)
                .put("metric", "Running").put("bdSeq", 0).put("seq", i).put("publishTs", t);
            String segment = "samples/" + Segments.token("synthetic-site:line2:station2") + "/" + Segments.timeBucket(t);
            ObjectNode n = Segments.header(segment);
            n.putObject("entries").putObject(Canonical.utf8(Canonical.bytes(id))).put("sourceTs", t);
            assertEquals(n.toString(), Segments.read(segment, n.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString());
        }
    }

    @Test void aStoredSegmentIsReadAsStrictlyAsAnyFile() {
        for (String bad : new String[] {"{\"segmentVersion\":1,\"segment\":\"head\",\"segment\":\"head\"}", "{\"segmentVersion\":1,\"segment\":\"head\"} {}",
                "{\"segmentVersion\":1,\"segment\":\"head\",\"x\":NaN}", "{\"segmentVersion\":2,\"segment\":\"head\"}", "{\"segmentVersion\":1,\"segment\":\"tail\"}"})
            assertThrows(IllegalArgumentException.class, () -> Segments.read("head", bad.getBytes(java.nio.charset.StandardCharsets.UTF_8)), bad);
    }
}
