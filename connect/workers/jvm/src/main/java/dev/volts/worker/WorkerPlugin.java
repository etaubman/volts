package dev.volts.worker;

/** Implementations retain vendor handles locally. A lost receipt is uncertain. */
public interface WorkerPlugin {
    String name();
    boolean idempotent();
    default void beforeCredit() {}
    boolean apply(String eventId, byte[] payload) throws Exception;
    void checkpoint(long through) throws Exception;
}
