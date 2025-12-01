package io.extio.learn.config;

import io.helidon.config.Config;
import io.helidon.config.ConfigFilters; // <--- Import this
import io.helidon.config.ConfigSources;

public class AppConfig {

    public static final String LEDGER_PATH;
    public static final int RING_BUFFER_SIZE;
    public static final int HTTP_PORT;
    public static final String DB_URL;
    public static final String DB_USER;
    public static final String DB_PASS;

    static {
        Config config = Config.builder()
                .sources(
                        ConfigSources.environmentVariables(),
                        ConfigSources.classpath("application.properties")
                )
                // CORRECTED FIX for Helidon 4:
                .addFilter(ConfigFilters.valueResolving())
                .build();

        LEDGER_PATH = config.get("app.ledger.path").asString().orElse("bank-ledger");
        RING_BUFFER_SIZE = config.get("app.ring.size").asInt().orElse(131072);
        HTTP_PORT = config.get("server.port").asInt().orElse(8080);

        DB_URL = config.get("db.url").asString()
                .orElseThrow(() -> new IllegalStateException("Missing db.url"));

        DB_USER = config.get("db.user").asString().orElse("postgres");
        DB_PASS = config.get("db.pass").asString().orElse("password");

        System.out.println("Configuration Loaded via Helidon Config");
    }
}