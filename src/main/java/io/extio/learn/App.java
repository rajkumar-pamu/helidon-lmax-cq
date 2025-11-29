package io.extio.learn;

import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.util.DaemonThreadFactory;
import io.extio.learn.config.AppConfig;
import io.extio.learn.core.TransactionEngine;
import io.extio.learn.model.BankEvent;
import io.extio.learn.persistence.AsyncReplicator; // Import this
import io.extio.learn.persistence.DatabaseService;
import io.extio.learn.persistence.LedgerService;
import io.extio.learn.web.BankRouter;
import io.helidon.webserver.WebServer;

public class App {

    public static void main(String[] args) {
        System.out.println("Starting HFT Engine (Full Architecture)...");

        // 1. Persistence Layers
        LedgerService ledger = new LedgerService(AppConfig.LEDGER_PATH);
        DatabaseService dbService = new DatabaseService();

        // 2. Start Async DB Replicator (Background Thread)
        // This will sync Chronicle Queue -> Postgres
        AsyncReplicator replicator = new AsyncReplicator(ledger.getQueue());
        Thread replicatorThread = new Thread(replicator);
        replicatorThread.setName("Async-DB-Replicator");
        replicatorThread.start();

        // 3. Engine
        TransactionEngine engine = new TransactionEngine(ledger, dbService);

        // 4. Disruptor
        Disruptor<BankEvent> disruptor = new Disruptor<>(
                BankEvent::new,
                AppConfig.RING_BUFFER_SIZE,
                DaemonThreadFactory.INSTANCE
        );
        disruptor.handleEventsWith(engine);
        RingBuffer<BankEvent> ringBuffer = disruptor.start();

        // 5. Web
        BankRouter router = new BankRouter(ringBuffer);
        WebServer.builder()
                .port(AppConfig.HTTP_PORT)
                .routing(router::routing)
                .build()
                .start();

        System.out.println("System Live on port " + AppConfig.HTTP_PORT);
    }
}