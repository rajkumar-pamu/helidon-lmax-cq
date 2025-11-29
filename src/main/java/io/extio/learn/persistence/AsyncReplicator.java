package io.extio.learn.persistence;

import io.extio.learn.config.AppConfig;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

public class AsyncReplicator implements Runnable {

    private final ChronicleQueue queue;
    private volatile boolean running = true;
    private static final int BATCH_SIZE = 100;

    public AsyncReplicator(ChronicleQueue queue) {
        this.queue = queue;
    }

    @Override
    public void run() {
        System.out.println("🔄 Async DB Replicator Started...");

        ExcerptTailer tailer = queue.createTailer();
        tailer.toEnd();

        while (running) {
            try (Connection conn = DriverManager.getConnection(AppConfig.DB_URL, AppConfig.DB_USER, AppConfig.DB_PASS)) {
                conn.setAutoCommit(false);
                System.out.println("DB Connection Established");

                String insertLedger = "INSERT INTO ledger (source_acc, dest_acc, amount, ts) VALUES (?, ?, ?, ?)";
                String updateSrc = "UPDATE accounts SET balance = balance - ? WHERE id = ?";
                String updateDst = "UPDATE accounts SET balance = balance + ? WHERE id = ?";

                // Initialize it to the current position.
                long batchStartIndex = tailer.index();

                try (PreparedStatement psLedger = conn.prepareStatement(insertLedger);
                     PreparedStatement psSrc = conn.prepareStatement(updateSrc);
                     PreparedStatement psDst = conn.prepareStatement(updateDst)) {

                    int batchCount = 0;

                    while (running) {
                        boolean found = tailer.readDocument(r -> {
                            r.read("txn").marshallable(m -> {
                                try {
                                    long src = m.read("src").int64();
                                    long dst = m.read("dst").int64();
                                    long amt = m.read("amt").int64();
                                    long ts = m.read("ts").int64();

                                    psLedger.setLong(1, src);
                                    psLedger.setLong(2, dst);
                                    psLedger.setLong(3, amt);
                                    psLedger.setLong(4, ts);
                                    psLedger.addBatch();

                                    psSrc.setLong(1, amt);
                                    psSrc.setLong(2, src);
                                    psSrc.addBatch();

                                    psDst.setLong(1, amt);
                                    psDst.setLong(2, dst);
                                    psDst.addBatch();

                                } catch (SQLException e) {
                                    throw new RuntimeException("Mapping Error", e);
                                }
                            });
                        });

                        if (found) {
                            batchCount++;
                            if (batchCount >= BATCH_SIZE) {
                                flushBatch(conn, psLedger, psSrc, psDst);
                                batchCount = 0;
                                // SUCCESS: Move the checkpoint forward
                                batchStartIndex = tailer.index();
                            }
                        } else {
                            if (batchCount > 0) {
                                flushBatch(conn, psLedger, psSrc, psDst);
                                batchCount = 0;
                                // SUCCESS: Move the checkpoint forward
                                batchStartIndex = tailer.index();
                            }
                            try { Thread.sleep(10); } catch (InterruptedException ignored) {}
                        }
                    }
                } catch (SQLException | RuntimeException e) {
                    System.err.println("Connection Lost during batch! Rewinding tailer...");
                    tailer.moveToIndex(batchStartIndex);
                    throw e;
                }

            } catch (Exception e) {
                System.err.println("DB Error: " + e.getMessage());
                System.err.println("Reconnecting in 5 seconds...");
                try { Thread.sleep(5000); } catch (InterruptedException ignored) {}
            }
        }
    }

    private void flushBatch(Connection conn, PreparedStatement psLedger, PreparedStatement psSrc, PreparedStatement psDst) throws SQLException {
        psLedger.executeBatch();
        psSrc.executeBatch();
        psDst.executeBatch();
        conn.commit();
    }

    public void stop() {
        this.running = false;
    }
}