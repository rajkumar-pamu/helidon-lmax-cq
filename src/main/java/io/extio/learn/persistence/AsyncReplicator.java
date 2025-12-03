package io.extio.learn.persistence;

import io.extio.learn.config.AppConfig;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;

import java.io.*;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;

public class AsyncReplicator implements Runnable {

    private final ChronicleQueue queue;
    private volatile boolean running = true;
    private static final int BATCH_SIZE = 100;
    private static final String STATE_FILE = "/tmp/replicator.state";

    // Synchronization Latch
    private final CountDownLatch startupLatch = new CountDownLatch(1);
    private final long targetIndexOnStartup;

    public AsyncReplicator(ChronicleQueue queue) {
        this.queue = queue;

        // 1. Determine the "High Water Mark" (Last index currently in queue)
        // We create a temporary tailer to find the end without moving the main tailer
        try (ExcerptTailer tempTailer = queue.createTailer()) {
            this.targetIndexOnStartup = tempTailer.toEnd().index();
        }
        System.out.println("Wait-for-Sync Target Index: " + Long.toHexString(targetIndexOnStartup));
    }

    /**
     * Blocking method called by App.main()
     * Waits until Replicator has processed all pending events.
     */
    public void awaitStartupSync() throws InterruptedException {
        System.out.println("Waiting for Ledger -> DB Sync...");
        startupLatch.await(); // Blocks here until countDown() is called
        System.out.println("Sync Complete. DB is up to date.");
    }

    @Override
    public void run() {
        System.out.println("Async DB Replicator Started...");

        ExcerptTailer tailer = queue.createTailer();

        // 2. Recover last position (Resume instead of Skip)
        long lastIndex = loadLastIndex();
        if (lastIndex > 0) {
            System.out.println("Resuming replication from index: " + Long.toHexString(lastIndex));
            tailer.moveToIndex(lastIndex);
        } else {
            tailer.toStart();
        }

        // Check if we are already caught up (empty queue case)
        if (tailer.index() >= targetIndexOnStartup) {
            startupLatch.countDown();
        }

        while (running) {
            try (Connection conn = DriverManager.getConnection(AppConfig.DB_URL, AppConfig.DB_USER, AppConfig.DB_PASS)) {
                conn.setAutoCommit(false);

                // [CRITICAL] Idempotent Transaction Logic using Postgres CTE
                // 1. Try to INSERT into Ledger.
                // 2. If 'txn_ref' exists (ON CONFLICT), do nothing and return NULL.
                // 3. If INSERT succeeds, return 'amount'.
                // 4. Update Accounts ONLY if 'amount' was returned (EXISTS clause).
                String atomicSql =
                        "WITH new_txn AS ( " +
                                "    INSERT INTO ledger (txn_ref, source_acc, dest_acc, amount, ts) " +
                                "    VALUES (?, ?, ?, ?, ?) " +
                                "    ON CONFLICT (txn_ref) DO NOTHING " +
                                "    RETURNING amount " +
                                ") " +
                                "UPDATE accounts SET balance = CASE " +
                                "    WHEN id = ? THEN balance - (SELECT amount FROM new_txn) " + // Source
                                "    WHEN id = ? THEN balance + (SELECT amount FROM new_txn) " + // Dest
                                "    ELSE balance END " +
                                "WHERE id IN (?, ?) AND EXISTS (SELECT 1 FROM new_txn)";

                try (PreparedStatement psAtomic = conn.prepareStatement(atomicSql)) {

                    int batchCount = 0;
                    long currentBatchIndex = tailer.index();

                    while (running) {
                        boolean found = tailer.readDocument(r -> {
                            r.read("txn").marshallable(m -> {
                                try {
                                    long txnId = m.read("id").int64();
                                    long src = m.read("src").int64();
                                    long dst = m.read("dst").int64();
                                    long amt = m.read("amt").int64();
                                    long ts = m.read("ts").int64();
                                    String ref = Long.toHexString(txnId).toUpperCase();

                                    // Param 1-5: Ledger Insert
                                    psAtomic.setString(1, ref);
                                    psAtomic.setLong(2, src);
                                    psAtomic.setLong(3, dst);
                                    psAtomic.setLong(4, amt);
                                    psAtomic.setLong(5, ts);

                                    // Param 6-7: Case Statement IDs
                                    psAtomic.setLong(6, src);
                                    psAtomic.setLong(7, dst);

                                    // Param 8-9: Where Clause IDs
                                    psAtomic.setLong(8, src);
                                    psAtomic.setLong(9, dst);

                                    psAtomic.addBatch();

                                } catch (SQLException e) {
                                    throw new RuntimeException("Mapping Error", e);
                                }
                            });
                        });

                        if (found) {
                            batchCount++;
                            currentBatchIndex = tailer.index();

                            // Check Sync Condition (Latch)
                            if (startupLatch.getCount() > 0 && currentBatchIndex >= targetIndexOnStartup) {
                                flushBatch(conn, psAtomic);
                                saveLastIndex(currentBatchIndex);
                                batchCount = 0;
                                startupLatch.countDown(); // <--- RELEASE MAIN THREAD
                            }
                            // Standard Batch Limit
                            else if (batchCount >= BATCH_SIZE) {
                                flushBatch(conn, psAtomic);
                                saveLastIndex(currentBatchIndex);
                                batchCount = 0;
                            }
                        } else {
                            // Queue Empty - Flush remaining
                            if (batchCount > 0) {
                                flushBatch(conn, psAtomic);
                                saveLastIndex(currentBatchIndex);
                                batchCount = 0;
                            }
                            // Release latch if we hit end of queue
                            if (startupLatch.getCount() > 0) {
                                startupLatch.countDown();
                            }
                            try { Thread.sleep(10); } catch (InterruptedException ignored) {}
                        }
                    }
                }
            } catch (Exception e) {
                System.err.println("DB Error: " + e.getMessage());
                // Don't spin too fast on DB outage
                try { Thread.sleep(5000); } catch (InterruptedException ignored) {}
            }
        }
    }

    private void flushBatch(Connection conn, PreparedStatement ps) throws SQLException {
        ps.executeBatch();
        conn.commit();
    }

    // --- Persistence Helpers ---

    private void saveLastIndex(long index) {
        try (DataOutputStream out = new DataOutputStream(new FileOutputStream(STATE_FILE))) {
            out.writeLong(index);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private long loadLastIndex() {
        File f = new File(STATE_FILE);
        if(!f.exists()) return 0;
        try (DataInputStream in = new DataInputStream(new FileInputStream(f))) {
            return in.readLong();
        } catch (IOException e) {
            return 0;
        }
    }

    public void stop() {
        this.running = false;
    }
}