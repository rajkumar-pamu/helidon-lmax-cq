package io.extio.learn.model;

/**
 * @author rpamu 29-11-2025
 */
public class Account {
    public long id;
    public long balance;
    public int status;
    public String currency;

    public Account(long id, long balance, int status, String currency) {
        this.id = id;
        this.balance = balance;
        this.status = status;
        this.currency = currency;
    }
}