package io.extio.learn.core;

import com.lmax.disruptor.EventHandler;
import io.extio.learn.model.Account;
import io.extio.learn.model.BankEvent;
import io.extio.learn.persistence.DatabaseService;
import io.extio.learn.persistence.LedgerService;
import net.openhft.chronicle.queue.ExcerptTailer;
import org.agrona.collections.Long2ObjectHashMap;

public class TransactionEngine implements EventHandler<BankEvent> {

    private final Long2ObjectHashMap<Account> accountStore = new Long2ObjectHashMap<>();
    private final LedgerService ledger;
    private final DatabaseService dbService;
    private final IdGenerator idGenerator = new IdGenerator(1);

    // Constructor Injection
    public TransactionEngine(LedgerService ledger, DatabaseService dbService) {
        this.ledger = ledger;
        this.dbService = dbService;

        // 1. Load Snapshot (DB)
        loadFromPostgres();

        // 2. Replay Recent Events (Journal)
//        recoverStateFromLedger();
    }

    private void loadFromPostgres() {
        // This populates the accountStore map
        dbService.loadAccountsIntoMemory(accountStore);
    }

    private void recoverStateFromLedger() {
        System.out.println("Checking Ledger for recent transactions...");
        ExcerptTailer tailer = ledger.getQueue().createTailer();
        tailer.toStart();

        long count = 0;
        while (tailer.readDocument(r -> {
            r.read("txn").marshallable(m -> {
                long srcId = m.read("src").int64();
                long dstId = m.read("dst").int64();
                long amt = m.read("amt").int64();
                m.read("ts").int64();

                Account src = accountStore.get(srcId);
                Account dst = accountStore.get(dstId);

                // Only apply if accounts exist (loaded from DB)
                if (src != null && dst != null) {
                    src.balance -= amt;
                    dst.balance += amt;
                }
            });
        })) {
            count++;
        }
        System.out.println("Replayed " + count + " transactions on top of DB snapshot.");
    }

    @Override
    public void onEvent(BankEvent event, long sequence, boolean endOfBatch) {
        try {
            if (event.type == BankEvent.Type.BALANCE_CHECK) {
                handleBalanceCheck(event);
            } else {
                handleTransfer(event);
            }
        } catch (Exception e) {
            if(event.responseBridge != null)
                event.responseBridge.complete("{\"status\":\"ERROR\"}");
        } finally {
            event.reset();
        }
    }

    private void handleBalanceCheck(BankEvent event) {
        Account acc = accountStore.get(event.sourceId);
        if (acc == null) {
            event.responseBridge.complete("{\"status\":\"NOT_FOUND\"}");
        } else {
            String json = "{\"id\":" + acc.id +
                    ", \"balance\":" + acc.balance +
                    ", \"currency\":\"" + acc.currency + "\"}";
            event.responseBridge.complete(json);
        }
    }

/*    private void handleTransfer(BankEvent event) {
        Account src = accountStore.get(event.sourceId);
        Account dst = accountStore.get(event.destId);

        if (src == null || dst == null) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Account Not Found\"}");
            return;
        }
        if (src.balance < event.amount) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Insufficient Funds\"}");
            return;
        }

        // 1. Persist to Disk (Journal)
        ledger.writeTransaction(event.sourceId, event.destId, event.amount);

        // 2. Update Memory
        src.balance -= event.amount;
        dst.balance += event.amount;

        event.responseBridge.complete("{\"status\":\"SUCCESS\"}");
    }*/


    private void handleTransfer(BankEvent event) {
        Account src = accountStore.get(event.sourceId);
        Account dst = accountStore.get(event.destId);

        // 1. Check Existence
        if (src == null || dst == null) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Account Not Found\"}");
            return;
        }

        // 2. [NEW] Check Status (1 = Active)
        if (src.status != 1 || dst.status != 1) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Account Inactive\"}");
            return;
        }

        // 3. [NEW] Check Currency Match
        if (!src.currency.equals(dst.currency)) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Currency Mismatch\"}");
            return;
        }

        // 4. Check Balance
        if (src.balance < event.amount) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Insufficient Funds\"}");
            return;
        }

        // --- EXECUTION ---

        long txnId = idGenerator.nextId();

        // 5. Persist to Disk
        ledger.writeTransaction(txnId, event.sourceId, event.destId, event.amount);
        // 6. Update Memory
        src.balance -= event.amount;
        dst.balance += event.amount;

        String txnRef = Long.toHexString(txnId).toUpperCase();

        event.responseBridge.complete(
                "{\"status\":\"SUCCESS\", \"reference\":\"" + txnRef + "\"}"
        );
    }
}