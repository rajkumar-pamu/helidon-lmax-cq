package io.extio.learn.core;

import com.lmax.disruptor.EventHandler;
import io.extio.learn.model.Account;
import io.extio.learn.model.BankEvent;
import io.extio.learn.persistence.DatabaseService;
import io.extio.learn.persistence.LedgerService;
import net.openhft.chronicle.map.ChronicleMap;

import java.io.File;
import java.io.IOException;

public class TransactionEngine implements EventHandler<BankEvent> {

    // Off-Heap Storage (Millions of accounts, low GC overhead)
    private final ChronicleMap<Long, Account> accountStore;

    private final LedgerService ledger;
    private final DatabaseService dbService;
    private final IdGenerator idGenerator = new IdGenerator(1);

    public TransactionEngine(LedgerService ledger, DatabaseService dbService) {
        this.ledger = ledger;
        this.dbService = dbService;

        // 1. Initialize Off-Heap Map
        // We use .of() as the modern factory method
        try {
            this.accountStore = ChronicleMap
                    .of(Long.class, Account.class)
                    .name("account-store")
                    .averageValueSize(128) // Estimated serialized size of an Account
                    .entries(1_000_000)    // Fixed capacity
                    .createOrRecoverPersistedTo(new File("/tmp/account_state.dat"));

            System.out.println("Off-Heap Account Store Initialized.");
        } catch (IOException e) {
            throw new RuntimeException("Failed to create ChronicleMap", e);
        }

        // 2. Load Snapshot from DB
        // Since we wait for the AsyncReplicator to sync on startup (in App.java),
        // loading from Postgres guarantees we have the most up-to-date state.
        System.out.println("Loading state from Postgres...");
        loadFromPostgres();

        // Note: We do NOT replay the ledger here because we trust the DB
        // is fully synced via the startupLatch in App.main().
    }

    private void loadFromPostgres() {
        // Passes the ChronicleMap to be populated by the DB Service
        dbService.loadAccountsIntoMemory(accountStore);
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
            e.printStackTrace();
        } finally {
            event.reset();
        }
    }

    private void handleBalanceCheck(BankEvent event) {
        // 'get' deserializes the object from off-heap memory to heap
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

    private void handleTransfer(BankEvent event) {
        // 1. Retrieve current state (Deserializes from Off-Heap to Heap)
        Account src = accountStore.get(event.sourceId);
        Account dst = accountStore.get(event.destId);

        // 2. Check Existence
        if (src == null || dst == null) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Account Not Found\"}");
            return;
        }

        // 3. Check Status (1 = Active)
        if (src.status != 1 || dst.status != 1) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Account Inactive\"}");
            return;
        }

        // 4. Check Currency Match
        if (!src.currency.equals(dst.currency)) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Currency Mismatch\"}");
            return;
        }

        // 5. Check Balance
        if (src.balance < event.amount) {
            event.responseBridge.complete("{\"status\":\"FAILED\", \"reason\":\"Insufficient Funds\"}");
            return;
        }

        // --- EXECUTION ---

        long txnId = idGenerator.nextId();

        // 6. Persist to Disk (Journal / Chronicle Queue)
        // This is our durability guarantee before we modify memory
        ledger.writeTransaction(txnId, event.sourceId, event.destId, event.amount);

        // 7. Update Memory (Heap Objects)
        src.balance -= event.amount;
        dst.balance += event.amount;

        // 8. PERSIST TO MAP (Crucial for Serialized Objects)
        // Since 'Account' is Serializable (not a flyweight), we modified the heap copy.
        // We MUST put it back into the map to serialize the new state to off-heap memory.
        accountStore.put(event.sourceId, src);
        accountStore.put(event.destId, dst);

        String txnRef = Long.toHexString(txnId).toUpperCase();

        event.responseBridge.complete(
                "{\"status\":\"SUCCESS\", \"reference\":\"" + txnRef + "\"}"
        );
    }
}