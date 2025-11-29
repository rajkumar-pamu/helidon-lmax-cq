package io.extio.learn.model;
import java.util.concurrent.CompletableFuture;

/**
 * @author rpamu 29-11-2025
 */
public class BankEvent {
    public enum Type { TRANSFER, BALANCE_CHECK }

    public Type type;
    public long sourceId;
    public long destId;
    public long amount;
    public CompletableFuture<String> responseBridge;

    public void reset() {
        this.responseBridge = null;
        this.type = null;
    }
}