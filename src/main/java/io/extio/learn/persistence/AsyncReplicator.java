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

    private final CountDownLatch startupLatch = new CountDownLatch(1);
    private final long targetIndexOnStartup;

    public AsyncReplicator(ChronicleQueue queue) {
        this.queue = queue;
        try (ExcerptTailer tempTailer = queue.createTailer()) {
            this.targetIndexOnStartup = tempTailer.toEnd().index();
        }
        System.out.println("Wait-for-Sync Target Index: " + Long.toHexString(targetIndexOnStartup));
    }

    public void awaitStartupSync() throws InterruptedException {
        System.out.println("Waiting for Ledger -> DB Sync...");
        startupLatch.await();
        System.out.println("Sync Complete. DB is up to date.");
    }

    @Override
    public void run() {
        System.out.println("Async DB Replicator Started...");
        ExcerptTailer tailer = queue.createTailer();

        long lastIndex = loadLastIndex();
        if (lastIndex > 0) tailer.moveToIndex(lastIndex);
        else tailer.toStart();

        if (tailer.index() >= targetIndexOnStartup) startupLatch.countDown();

        while (running) {
            try (Connection conn = DriverManager.getConnection(AppConfig.DB_URL, AppConfig.DB_USER, AppConfig.DB_PASS)) {
                conn.setAutoCommit(false);

                // [CHANGE] Added external_ref and user_id to INSERT
                String atomicSql =
                        "WITH new_txn AS ( " +
                                "    INSERT INTO ledger (txn_ref, source_acc, dest_acc, amount, ts, status, reason, external_ref, user_id) " +
                                "    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) " +
                                "    ON CONFLICT (txn_ref) DO NOTHING " +
                                "    RETURNING amount, status " +
                                ") " +
                                "UPDATE accounts SET balance = CASE " +
                                "    WHEN id = ? THEN balance - (SELECT amount FROM new_txn) " +
                                "    WHEN id = ? THEN balance + (SELECT amount FROM new_txn) " +
                                "    ELSE balance END " +
                                "WHERE id IN (?, ?) " +
                                "AND EXISTS (SELECT 1 FROM new_txn WHERE status = 1)";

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
                                    int status = m.read("st").int32();
                                    String reason = m.read("rsn").text();
                                    // [CHANGE] Read new fields
                                    String xref = m.read("xref").text();
                                    String userId = m.read("uid").text();

                                    String ref = Long.toHexString(txnId).toUpperCase();

                                    // Param 1-9: Ledger Insert
                                    psAtomic.setString(1, ref);
                                    psAtomic.setLong(2, src);
                                    psAtomic.setLong(3, dst);
                                    psAtomic.setLong(4, amt);
                                    psAtomic.setLong(5, ts);
                                    psAtomic.setInt(6, status);
                                    psAtomic.setString(7, reason);
                                    psAtomic.setString(8, xref);   // <--- Bind
                                    psAtomic.setString(9, userId); // <--- Bind

                                    // Param 10-11: Update IDs
                                    psAtomic.setLong(10, src);
                                    psAtomic.setLong(11, dst);

                                    // Param 12-13: Where IDs
                                    psAtomic.setLong(12, src);
                                    psAtomic.setLong(13, dst);

                                    psAtomic.addBatch();

                                } catch (SQLException e) {
                                    throw new RuntimeException("Mapping Error", e);
                                }
                            });
                        });

                        if (found) {
                            batchCount++;
                            currentBatchIndex = tailer.index();
                            if (startupLatch.getCount() > 0 && currentBatchIndex >= targetIndexOnStartup) {
                                flushBatch(conn, psAtomic);
                                saveLastIndex(currentBatchIndex);
                                batchCount = 0;
                                startupLatch.countDown();
                            } else if (batchCount >= BATCH_SIZE) {
                                flushBatch(conn, psAtomic);
                                saveLastIndex(currentBatchIndex);
                                batchCount = 0;
                            }
                        } else {
                            if (batchCount > 0) {
                                flushBatch(conn, psAtomic);
                                saveLastIndex(currentBatchIndex);
                                batchCount = 0;
                            }
                            if (startupLatch.getCount() > 0) startupLatch.countDown();
                            try { Thread.sleep(10); } catch (InterruptedException ignored) {}
                        }
                    }
                }
            } catch (Exception e) {
                System.err.println("DB Error: " + e.getMessage());
                try { Thread.sleep(5000); } catch (InterruptedException ignored) {}
            }
        }
    }

    private void flushBatch(Connection conn, PreparedStatement ps) throws SQLException {
        ps.executeBatch();
        conn.commit();
    }

    private void saveLastIndex(long index) {
        try (DataOutputStream out = new DataOutputStream(new FileOutputStream(STATE_FILE))) {
            out.writeLong(index);
        } catch (IOException e) { e.printStackTrace(); }
    }

    private long loadLastIndex() {
        File f = new File(STATE_FILE);
        if(!f.exists()) return 0;
        try (DataInputStream in = new DataInputStream(new FileInputStream(f))) {
            return in.readLong();
        } catch (IOException e) { return 0; }
    }

    public void stop() { this.running = false; }
}