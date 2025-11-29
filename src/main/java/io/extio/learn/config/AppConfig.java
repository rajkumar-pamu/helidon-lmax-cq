package io.extio.learn.config;

/**
 * @author rpamu 29-11-2025
 */
public class AppConfig {
    // 1. Ledger Path (Variable as requested)
    public static final String LEDGER_PATH = "bank-ledger";

    // 2. Ring Buffer Size (Must be power of 2, e.g., 65536, 131072)
    public static final int RING_BUFFER_SIZE = 131072;

    // 3. Port
    public static final int HTTP_PORT = 8080;

    // DB Config
    public static final String DB_URL = "jdbc:postgresql://192.168.1.99:54321/fastpath_db"; // Update DB Name
    public static final String DB_USER = "az_postgress_user"; // Update User
    public static final String DB_PASS = "NwQsR@404#123"; // Update Password
}