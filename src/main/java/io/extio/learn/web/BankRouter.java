package io.extio.learn.web;

import com.dslplatform.json.DslJson;
import com.dslplatform.json.runtime.Settings;
import com.lmax.disruptor.RingBuffer;
import io.extio.learn.model.BankEvent;
import io.extio.learn.model.TransferRequest;
import io.helidon.webserver.http.HttpRules;
import io.helidon.webserver.http.ServerRequest;
import io.helidon.webserver.http.ServerResponse;

import java.util.concurrent.CompletableFuture;

/**
 * @author rpamu 29-11-2025
 */
public class BankRouter {

    private final RingBuffer<BankEvent> ringBuffer;
    private final DslJson<Object> dslJson;

    public BankRouter(RingBuffer<BankEvent> ringBuffer) {
        this.ringBuffer = ringBuffer;
        this.dslJson = new DslJson<>(Settings.withRuntime().includeServiceLoader());
    }

    public void routing(HttpRules rules) {
        rules.post("/transfer", this::transfer);
        rules.get("/balance/{id}", this::balance);
    }

    private void transfer(ServerRequest req, ServerResponse res) {
        try {
            byte[] bytes = req.content().as(byte[].class);
            TransferRequest dto = dslJson.deserialize(TransferRequest.class, bytes, bytes.length);

            CompletableFuture<String> future = new CompletableFuture<>();
            ringBuffer.publishEvent((e, s) -> {
                e.type = BankEvent.Type.TRANSFER;
                e.sourceId = dto.source_acc;
                e.destId = dto.dest_acc;
                e.amount = dto.amt;
                e.responseBridge = future;
            });

            String result = future.get();
            int code = result.contains("SUCCESS") ? 200 : 409;
            res.status(code).header("Content-Type", "application/json").send(result);
        } catch (Exception e) {
            res.status(500).send("{\"status\":\"INTERNAL_ERROR\"}");
        }
    }

    private void balance(ServerRequest req, ServerResponse res) {
        try {
            long id = Long.parseLong(req.path().pathParameters().get("id"));
            CompletableFuture<String> future = new CompletableFuture<>();
            ringBuffer.publishEvent((e, s) -> {
                e.type = BankEvent.Type.BALANCE_CHECK;
                e.sourceId = id;
                e.responseBridge = future;
            });

            String result = future.get();
            int code = result.contains("NOT_FOUND") ? 404 : 200;
            res.status(code).header("Content-Type", "application/json").send(result);
        } catch (Exception e) {
            res.status(400).send("Invalid ID");
        }
    }
}