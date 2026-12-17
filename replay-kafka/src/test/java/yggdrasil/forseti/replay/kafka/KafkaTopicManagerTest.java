package yggdrasil.forseti.replay.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** {@link KafkaTopicManager#awaitListed}: new topics that a broker lists only after a moment are waited for; ones never listed are
 *  returned after the timeout, so the topic-settings assertion still reports them. No broker needed. */
class KafkaTopicManagerTest {
    @Test void waitsUntilEveryNewTopicIsListed() {
        AtomicInteger calls = new AtomicInteger();
        Set<String> missing = KafkaTopicManager.awaitListed(Set.of("a", "b"),
            () -> calls.incrementAndGet() < 3 ? Set.of("a") : Set.of("a", "b", "other"), 5_000, 1);
        assertTrue(missing.isEmpty());
        assertEquals(3, calls.get());
    }

    @Test void returnsTheTopicsStillMissingAfterTheTimeout() {
        Set<String> missing = KafkaTopicManager.awaitListed(Set.of("a", "b"), () -> Set.of("a"), 50, 5);
        assertEquals(Set.of("b"), missing);
    }
}
