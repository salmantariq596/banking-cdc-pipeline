package com.bankingcdc.masking;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Copies the CUSTOMERS and ACCOUNTS CDC topics with PII masked in {@code before} and {@code after}.
 * Fails closed: a column is passed through only if it is listed as safe, so a column added to the
 * source later is masked until someone reviews it. Field types never change.
 */
final class MaskingTopology {

    /** Outside {@code banking.BankingDB.dbo.*}, so source consumers never pick these up. */
    static final String PREFIX = "banking.masked.";
    static final List<String> TABLES = List.of("CUSTOMERS", "ACCOUNTS");

    private static final Map<String, Set<String>> SAFE = Map.of(
            // risk_rating: LOW/MEDIUM/HIGH, reviewed as not PII (ADR-0021); same list as Bronze
            "CUSTOMERS", Set.of("customer_id", "customer_number", "created_at", "updated_at",
                    "risk_rating"),
            "ACCOUNTS", Set.of("account_id", "customer_id", "account_type", "currency",
                    "current_balance", "credit_limit", "status", "opened_at", "updated_at"));

    private MaskingTopology() {}

    static String source(String table) {
        return "banking.BankingDB.dbo." + table;
    }

    static Topology build(Masks masks, String registryUrl) {
        var avro = new GenericAvroSerde();
        avro.configure(Map.of("schema.registry.url", registryUrl), false);

        var builder = new StreamsBuilder();
        for (String table : TABLES) {
            // Keys hold only the numeric primary key, so they pass through; so do tombstones.
            builder.stream(source(table), Consumed.with(Serdes.ByteArray(), avro))
                    .mapValues(envelope -> maskEnvelope(table, envelope, masks))
                    .to(PREFIX + table, Produced.with(Serdes.ByteArray(), avro));
        }
        return builder.build();
    }

    private static GenericRecord maskEnvelope(String table, GenericRecord envelope, Masks masks) {
        if (envelope == null) {
            return null;
        }
        var copy = new GenericData.Record((GenericData.Record) envelope, false);
        for (String image : List.of("before", "after")) {
            var row = (GenericData.Record) envelope.get(image);
            if (row != null) {
                copy.put(image, maskRow(table, row, masks));
            }
        }
        return copy;
    }

    private static GenericRecord maskRow(String table, GenericData.Record row, Masks masks) {
        var copy = new GenericData.Record(row, false);
        for (Schema.Field field : row.getSchema().getFields()) {
            String name = field.name();
            Object value = row.get(name);
            if (value == null || SAFE.get(table).contains(name)) {
                continue;
            }
            if (value instanceof CharSequence text) {
                copy.put(name, maskText(name, text.toString(), masks));
            } else if (field.schema().isNullable()) {
                copy.put(name, null); // dates and numbers have no masked form of the same type
            } else {
                // Names the column only; the value must never reach a log.
                throw new IllegalStateException("Cannot mask required column " + table + "." + name);
            }
        }
        return copy;
    }

    private static String maskText(String column, String value, Masks masks) {
        return switch (column) {
            case "email" -> Masks.email(value);
            case "phone_number", "account_number" -> Masks.lastFour(value);
            default -> masks.pseudonym(value);
        };
    }
}
