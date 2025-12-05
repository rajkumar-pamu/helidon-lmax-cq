package io.extio.learn.persistence;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;

public class LedgerService {
    private final ChronicleQueue queue;
    private final ExcerptAppender appender;

    public LedgerService(String path) {
        System.out.println("Initializing Ledger at: " + path);
        this.queue = SingleChronicleQueueBuilder.binary(path).build();
        this.appender = queue.acquireAppender();
    }

    // [CHANGE] Added xref and userId to signature and wire format
    public void writeTransaction(long txnId, long src, long dst, long amt, int status, String reason, String xref, String userId) {
        appender.writeDocument(w -> {
            w.write("txn").marshallable(m -> {
                m.write("id").int64(txnId);
                m.write("src").int64(src);
                m.write("dst").int64(dst);
                m.write("amt").int64(amt);
                m.write("ts").int64(System.currentTimeMillis());
                m.write("st").int32(status);
                m.write("rsn").text(reason);
                m.write("xref").text(xref);
                m.write("uid").text(userId);
            });
        });
    }

    public ChronicleQueue getQueue() {
        return queue;
    }
}