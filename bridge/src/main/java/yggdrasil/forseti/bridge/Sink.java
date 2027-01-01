package yggdrasil.forseti.bridge;

/** Where encoded records go: the Kafka writer in a run, a list in the tests. A failed write throws {@link BridgeFailure}. */
public interface Sink extends AutoCloseable {
    void send(Records.Out record);
    /** {@code acknowledged} runs once the record is acknowledged, on any thread, and never when it failed. */
    default void send(Records.Out record, Runnable acknowledged) { send(record); acknowledged.run(); }
    /** Blocks until every record sent is acknowledged; throws when any of them failed. */
    void flush();
    @Override void close();
}
