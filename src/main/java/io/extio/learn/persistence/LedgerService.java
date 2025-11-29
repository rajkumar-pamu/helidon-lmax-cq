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

    public void writeTransaction(long src, long dst, long amt) {
        appender.writeDocument(w -> {
            w.write("txn").marshallable(m -> {
                m.write("src").int64(src);
                m.write("dst").int64(dst);
                m.write("amt").int64(amt);
                m.write("ts").int64(System.currentTimeMillis());
            });
        });
    }

    public ChronicleQueue getQueue() {
        return queue;
    }
}