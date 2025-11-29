package io.extio.learn.persistence;

import io.extio.learn.config.AppConfig;
import io.extio.learn.model.Account;
import org.agrona.collections.Long2ObjectHashMap;

import java.sql.*;

/**
 * @author rpamu 29-11-2025
 */
public class DatabaseService {

    public void loadAccountsIntoMemory(Long2ObjectHashMap<Account> map) {
        System.out.println("Connecting to PostgreSQL...");

        String sql = "SELECT id, balance, status, currency FROM accounts";

        try (Connection conn = DriverManager.getConnection(
                AppConfig.DB_URL, AppConfig.DB_USER, AppConfig.DB_PASS);
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            int count = 0;
            while (rs.next()) {
                long id = rs.getLong("id");
                long bal = rs.getLong("balance");
                int status = rs.getInt("status");
                String curr = rs.getString("currency");

                // Populate the Agrona Map directly
                map.put(id, new Account(id, bal, status, curr));
                count++;
            }
            System.out.println("Loaded " + count + " accounts from Postgres.");

        } catch (SQLException e) {
            throw new RuntimeException("Failed to load accounts from DB", e);
        }
    }
}