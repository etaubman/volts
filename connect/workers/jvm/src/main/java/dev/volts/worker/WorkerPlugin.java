package dev.volts.worker;

/** Implementations retain vendor handles locally. A lost receipt is uncertain. */
public interface WorkerPlugin {
    String name();
    boolean idempotent();
    default void beforeCredit() {}
    boolean apply(String eventId, byte[] payload) throws Exception;
    /** Persist through this ordinal before returning. Repeating an ordinal after restart must be safe. */
    void checkpoint(long through) throws Exception;
}
