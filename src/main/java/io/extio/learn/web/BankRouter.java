package io.extio.learn.web;

import com.dslplatform.json.DslJson;
import com.dslplatform.json.runtime.Settings;
import com.lmax.disruptor.RingBuffer;
import io.extio.learn.model.BankEvent;
import io.extio.learn.model.InboundRequest;
import io.extio.learn.model.ServiceResponse;
import io.helidon.webserver.http.HttpRules;
import io.helidon.webserver.http.ServerRequest;
import io.helidon.webserver.http.ServerResponse;

import java.util.concurrent.CompletableFuture;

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

            // [CRITICAL FIX] 1. Empty Body Check
            if (bytes == null || bytes.length == 0) {
                res.status(400).send("Empty Request Body");
                return;
            }

            InboundRequest dto = dslJson.deserialize(InboundRequest.class, bytes, bytes.length);

            // [CRITICAL FIX] 2. JSON Structure Validation
            // Prevent NullPointerException in the publisher if data is missing
            if (dto == null || dto.request_data == null) {
                res.status(400).send("Invalid JSON: 'request_data' is missing");
                return;
            }

            CompletableFuture<ServiceResponse> future = new CompletableFuture<>();

            ringBuffer.publishEvent((e, s) -> {
                e.type = BankEvent.Type.TRANSFER;
                e.sourceId = dto.request_data.source_acc;
                e.destId = dto.request_data.dest_acc;
                e.amount = dto.request_data.amt;
                e.identifier = dto.request_identifier;
                e.responseBridge = future;
            });

            ServiceResponse result = future.get();

            if (result.isSuccess()) {
                res.status(200)
                        .header("Content-Type", "application/json")
                        .send(result.payload);
            } else {
                res.status(result.status.httpCode)
                        .header("Content-Type", "text/plain")
                        .send(result.payload);
            }

        } catch (Exception e) {
            e.printStackTrace();
            res.status(500)
                    .header("Content-Type", "text/plain")
                    .send("Internal Server Error");
        }
    }

    private void balance(ServerRequest req, ServerResponse res) {
        try {
            long id = Long.parseLong(req.path().pathParameters().get("id"));
            CompletableFuture<ServiceResponse> future = new CompletableFuture<>();

            ringBuffer.publishEvent((e, s) -> {
                e.type = BankEvent.Type.BALANCE_CHECK;
                e.sourceId = id;
                e.responseBridge = future;
            });

            ServiceResponse result = future.get();

            if (result.isSuccess()) {
                res.status(200)
                        .header("Content-Type", "application/json")
                        .send(result.payload);
            } else {
                res.status(result.status.httpCode)
                        .header("Content-Type", "text/plain")
                        .send(result.payload);
            }

        } catch (Exception e) {
            res.status(400).send("Invalid ID Format");
        }
    }
}