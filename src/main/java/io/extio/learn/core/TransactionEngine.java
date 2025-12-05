package io.extio.learn.core;

import com.lmax.disruptor.EventHandler;
import io.extio.learn.model.Account;
import io.extio.learn.model.BankEvent;
import io.extio.learn.model.ServiceResponse;
import io.extio.learn.model.ServiceResponse.Status;
import io.extio.learn.persistence.DatabaseService;
import io.extio.learn.persistence.LedgerService;
import net.openhft.chronicle.map.ChronicleMap;
import org.agrona.collections.LongHashSet; // Requires 'agrona' dependency in pom.xml

import java.io.File;
import java.io.IOException;

public class TransactionEngine implements EventHandler<BankEvent> {

    // --- Off-Heap Storage ---
    private final ChronicleMap<Long, Account> accountStore;

    // --- Services ---
    private final LedgerService ledger;
    private final DatabaseService dbService;
    private final IdGenerator idGenerator = new IdGenerator(1);

    // --- Zero-GC Deduplication (Last 100k Requests) ---
    private static final int HISTORY_SIZE = 100_000;
    // Set capacity to 2x history to maintain low collision factor (0.65)
    private final LongHashSet dedupSet = new LongHashSet(200_000, 0.65f);
    private final long[] dedupHistory = new long[HISTORY_SIZE];
    private int historyCursor = 0;

    public TransactionEngine(LedgerService ledger, DatabaseService dbService) {
        this.ledger = ledger;
        this.dbService = dbService;

        // 1. Initialize Off-Heap Map (Persisted to /tmp)
        try {
            this.accountStore = ChronicleMap
                    .of(Long.class, Account.class)
                    .name("account-store")
                    .averageValueSize(128)
                    .entries(1_000_000)
                    .createOrRecoverPersistedTo(new File("/tmp/account_state.dat"));

            System.out.println("Loading state from Postgres...");
            loadFromPostgres();
        } catch (IOException e) {
            throw new RuntimeException("Failed to create ChronicleMap", e);
        }
    }

    private void loadFromPostgres() {
        // Hydrate the ChronicleMap from the Relational DB on startup
        dbService.loadAccountsIntoMemory(accountStore);
    }

    @Override
    public void onEvent(BankEvent event, long sequence, boolean endOfBatch) {
        try {
            // [CRITICAL GUARD] Ignore uninitialized or ghost events
            // This prevents NullPointerExceptions if the Router fails to publish correctly
            if (event.type == null || event.responseBridge == null) {
                return;
            }

            if (event.type == BankEvent.Type.BALANCE_CHECK) {
                handleBalanceCheck(event);
            } else {
                handleTransfer(event);
            }
        } catch (Exception e) {
            e.printStackTrace();
            // Attempt to reply with a 500 Error if the bridge is open
            if (event.responseBridge != null) {
                event.responseBridge.complete(new ServiceResponse(Status.INTERNAL_ERROR, "Internal Engine Error"));
            }
        } finally {
            // [CRITICAL] Reset event for reuse in the RingBuffer
            event.reset();
        }
    }

    private void handleBalanceCheck(BankEvent event) {
        Account acc = accountStore.get(event.sourceId);

        if (acc == null) {
            event.responseBridge.complete(new ServiceResponse(Status.NOT_FOUND, "Account Not Found"));
        } else {
            // Return JSON including internal status
            String json = "{\"id\":" + acc.id +
                    ", \"balance\":" + acc.balance +
                    ", \"currency\":\"" + acc.currency + "\"" +
                    ", \"status\":" + acc.status + "}";
            event.responseBridge.complete(new ServiceResponse(Status.SUCCESS, json));
        }
    }

    private void handleTransfer(BankEvent event) {
        long txnId = idGenerator.nextId();
        String internalRef = Long.toHexString(txnId).toUpperCase();

        // 1. Extract Headers (Safely handle nulls for robustness)
        String xref = (event.identifier != null && event.identifier.xref != null) ? event.identifier.xref : "N/A";
        String userId = (event.identifier != null && event.identifier.user_id != null) ? event.identifier.user_id : "N/A";

        // 2. [NEW] Deduplication Check (Zero-GC)
        if (isDuplicate(xref)) {
            // Log as failure for audit trail
            logFailure(txnId, event, "Duplicate Message", xref, userId);
            // Return HTTP 409 Conflict
            event.responseBridge.complete(new ServiceResponse(Status.DUPLICATE, "Duplicate Message"));
            return;
        }

        // 3. Retrieve Accounts (Off-Heap Deserialization)
        Account src = accountStore.get(event.sourceId);
        Account dst = accountStore.get(event.destId);

        // --- VALIDATION (Fail-Fast) ---

        if (src == null || dst == null) {
            logFailure(txnId, event, "Account Not Found", xref, userId);
            event.responseBridge.complete(new ServiceResponse(Status.NOT_FOUND, "Account Not Found"));
            return;
        }

        if (src.status != 1 || dst.status != 1) {
            logFailure(txnId, event, "Account Inactive", xref, userId);
            event.responseBridge.complete(new ServiceResponse(Status.INACTIVE, "Account Inactive"));
            return;
        }

        if (!src.currency.equals(dst.currency)) {
            logFailure(txnId, event, "Currency Mismatch", xref, userId);
            event.responseBridge.complete(new ServiceResponse(Status.BAD_REQUEST, "Currency Mismatch"));
            return;
        }

        if (src.balance < event.amount) {
            logFailure(txnId, event, "Insufficient Funds", xref, userId);
            event.responseBridge.complete(new ServiceResponse(Status.INSUFFICIENT_FUNDS, "Insufficient Funds"));
            return;
        }

        // --- EXECUTION (Success Path) ---

        // 4. Persist to Ledger (WAL - Write Ahead Log)
        // Status 1 = Success
        ledger.writeTransaction(txnId, event.sourceId, event.destId, event.amount, 1, "OK", xref, userId);

        // 5. Update Memory State
        src.balance -= event.amount;
        dst.balance += event.amount;

        // 6. Write back to Off-Heap Map (Re-serialization)
        accountStore.put(event.sourceId, src);
        accountStore.put(event.destId, dst);

        // 7. Construct Nested Success JSON
        String pass = (event.identifier != null) ? event.identifier.password : "null";
        String channel = (event.identifier != null) ? event.identifier.channel : "null";

        // Manual string building is 10x faster than Jackson/Gson here
        String successJson = "{" +
                "\"response_identifier\": {" +
                "\"xref\": \"" + xref + "\"," +
                "\"user_id\": \"" + userId + "\"," +
                "\"password\": \"" + pass + "\"," +
                "\"channel\": \"" + channel + "\"" +
                "}," +
                "\"response_data\": {" +
                "\"status\": \"SUCCESS\"," +
                "\"internal_ref\": \"" + internalRef + "\"" +
                "}" +
                "}";

        event.responseBridge.complete(new ServiceResponse(Status.SUCCESS, successJson));
    }

    /**
     * Optimized Deduplication using Primitive LongHashSet.
     * Returns true if the xref hash exists in the recent history.
     */
    private boolean isDuplicate(String xref) {
        if (xref == null || "N/A".equals(xref)) return false;

        // 1. Calculate Primitive Hash
        // Using String.hashCode() is efficient enough for this purpose.
        // For strictly collision-free hashing, use XXHash.
        long hash = xref.hashCode();

        // 2. Check Existence (O(1) - No Object Allocation)
        if (dedupSet.contains(hash)) {
            return true;
        }

        // 3. Add New Entry & Evict Oldest
        // Remove the oldest entry from the Set (FIFO eviction)
        long oldHash = dedupHistory[historyCursor];
        if (oldHash != 0) {
            dedupSet.remove(oldHash);
        }

        // Add new entry
        dedupSet.add(hash);
        dedupHistory[historyCursor] = hash;

        // Move Cursor (Ring Buffer)
        historyCursor++;
        if (historyCursor >= HISTORY_SIZE) {
            historyCursor = 0;
        }

        return false;
    }

    /**
     * Helper to log failures to the Ledger so we have an audit trail of rejected transactions.
     */
    private void logFailure(long txnId, BankEvent event, String reason, String xref, String userId) {
        // Status 0 = Fail
        ledger.writeTransaction(txnId, event.sourceId, event.destId, event.amount, 0, reason, xref, userId);
    }
}