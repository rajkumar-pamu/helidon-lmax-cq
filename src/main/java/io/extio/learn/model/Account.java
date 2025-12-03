package io.extio.learn.model;

import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesMarshallable;
import net.openhft.chronicle.bytes.BytesOut;

public class Account implements BytesMarshallable {
    public long id;
    public long balance;
    public int status;
    public String currency;

    public Account() {}

    public Account(long id, long balance, int status, String currency) {
        this.id = id;
        this.balance = balance;
        this.status = status;
        this.currency = currency;
    }

    @Override
    public void writeMarshallable(BytesOut<?> out) {
        out.writeLong(id);
        out.writeLong(balance);
        out.writeInt(status);
        out.writeUtf8(currency);
    }

    @Override
    public void readMarshallable(BytesIn<?> in) {
        this.id = in.readLong();
        this.balance = in.readLong();
        this.status = in.readInt();
        this.currency = in.readUtf8();
    }
}