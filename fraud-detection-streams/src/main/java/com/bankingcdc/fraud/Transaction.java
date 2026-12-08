package com.bankingcdc.fraud;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Set;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

/**
 * The fields the rules need from one CDC event. {@code amount} is the unsigned size of the movement.
 * {@code live} is false for snapshot rows, which build history but never raise alerts.
 */
public record Transaction(long id, long accountId, BigDecimal amount, long timeMillis, boolean live) {

    /** Movements a customer initiates. Incoming transfer legs and reversals are not behaviour. */
    private static final Set<String> COUNTED = Set.of("DEPOSIT", "WITHDRAWAL", "TRANSFER_DR");

    /** Null for anything the rules ignore: updates, deletes, tombstones and other types. */
    static Transaction fromEnvelope(GenericRecord envelope) {
        if (envelope == null) {
            return null;
        }
        String op = envelope.get("op").toString();
        if (!op.equals("c") && !op.equals("r")) {
            return null;
        }
        GenericRecord row = (GenericRecord) envelope.get("after");
        if (!COUNTED.contains(row.get("transaction_type").toString())) {
            return null;
        }
        return new Transaction(
                (Long) row.get("transaction_id"),
                (Long) row.get("account_id"),
                decimal(row, "amount").abs(),
                (Long) row.get("transaction_date"),
                op.equals("c"));
    }

    private static BigDecimal decimal(GenericRecord row, String field) {
        Schema schema = row.getSchema().getField(field).schema();
        int scale = ((Number) schema.getObjectProp("scale")).intValue();
        ByteBuffer buffer = ((ByteBuffer) row.get(field)).duplicate();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return new BigDecimal(new BigInteger(bytes), scale);
    }

    static Serde<Transaction> serde() {
        return Serdes.serdeFrom((topic, t) -> t == null ? null : t.toBytes(),
                (topic, data) -> data == null ? null : fromBytes(data));
    }

    private byte[] toBytes() {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeLong(id);
            out.writeLong(accountId);
            out.writeUTF(amount.toPlainString());
            out.writeLong(timeMillis);
            out.writeBoolean(live);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    private static Transaction fromBytes(byte[] data) {
        try (var in = new DataInputStream(new ByteArrayInputStream(data))) {
            return new Transaction(in.readLong(), in.readLong(), new BigDecimal(in.readUTF()),
                    in.readLong(), in.readBoolean());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
