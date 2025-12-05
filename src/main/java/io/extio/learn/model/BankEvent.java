package io.extio.learn.model;

import java.util.concurrent.CompletableFuture;

import io.extio.learn.model.InboundRequest.RequestIdentifier;

/**
 * @author rpamu 29-11-2025
 */
public class BankEvent {
    public enum Type {TRANSFER, BALANCE_CHECK}

    public Type type;
    public RequestIdentifier identifier;
    public long sourceId;
    public long destId;
    public long amount;

    // [CHANGE] Strongly typed future
    public CompletableFuture<ServiceResponse> responseBridge;

    public void reset() {
        this.responseBridge = null;
        this.type = null;
        this.identifier = null;
    }
}