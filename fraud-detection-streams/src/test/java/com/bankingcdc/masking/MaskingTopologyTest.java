package com.bankingcdc.masking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MaskingTopologyTest {

    private static final String REGISTRY = "mock://masking-test";
    private static final String KEY = "k".repeat(32);

    // loyalty_note and score stand for columns added to the source after the masking rules.
    private static final Schema ROW = SchemaBuilder.record("Value").fields()
            .requiredLong("customer_id")
            .requiredString("full_name")
            .requiredString("email")
            .optionalString("phone_number")
            .optionalString("national_id")
            .optionalInt("date_of_birth")
            .optionalString("loyalty_note")
            .endRecord();

    @AfterEach
    void dropRegistry() {
        MockSchemaRegistry.dropScope("masking-test");
    }

    private static GenericRecord row() {
        var row = new GenericData.Record(ROW);
        row.put("customer_id", 7L);
        row.put("full_name", "Test Person é");
        row.put("email", "jane.doe@example.com");
        row.put("phone_number", "+97150001234");
        row.put("national_id", null);
        row.put("date_of_birth", 4000);
        row.put("loyalty_note", "call jane");
        return row;
    }

    private static GenericRecord envelope(Schema rowSchema, GenericRecord before, GenericRecord after) {
        Schema optional = Schema.createUnion(Schema.create(Schema.Type.NULL), rowSchema);
        Schema schema = Schema.createRecord("Envelope", null, "test", false, List.of(
                new Schema.Field("op", Schema.create(Schema.Type.STRING)),
                new Schema.Field("before", optional),
                new Schema.Field("after", optional)));
        var envelope = new GenericData.Record(schema);
        envelope.put("op", "u");
        envelope.put("before", before);
        envelope.put("after", after);
        return envelope;
    }

    private static List<GenericRecord> run(String table, GenericRecord... values) {
        var avro = new GenericAvroSerde();
        avro.configure(Map.of("schema.registry.url", REGISTRY), false);
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        try (var driver = new TopologyTestDriver(
                MaskingTopology.build(new Masks(KEY), REGISTRY), props)) {
            var input = driver.createInputTopic(MaskingTopology.source(table),
                    Serdes.ByteArray().serializer(), avro.serializer());
            var output = driver.createOutputTopic(MaskingTopology.PREFIX + table,
                    Serdes.ByteArray().deserializer(), avro.deserializer());
            for (GenericRecord value : values) {
                input.pipeInput(new byte[] {1}, value);
            }
            return output.readValuesToList();
        }
    }

    @Test
    void bothImagesAreMaskedAndTombstonesPass() {
        var out = run("CUSTOMERS", envelope(ROW, row(), row()), null);

        assertEquals(2, out.size());
        assertNull(out.get(1));
        for (String image : List.of("before", "after")) {
            var masked = (GenericRecord) out.get(0).get(image);
            assertEquals(7L, masked.get("customer_id"));
            assertEquals(new Masks(KEY).pseudonym("Test Person é"), masked.get("full_name").toString());
            assertEquals("j***@e***.com", masked.get("email").toString());
            assertEquals("****1234", masked.get("phone_number").toString());
            assertNull(masked.get("national_id"));
            assertNull(masked.get("date_of_birth"));
            assertEquals(new Masks(KEY).pseudonym("call jane"), masked.get("loyalty_note").toString());
        }
    }

    @Test
    void accountNumberKeepsItsLastFourCharacters() {
        Schema schema = SchemaBuilder.record("Value").fields()
                .requiredLong("account_id").requiredString("account_number").endRecord();
        var row = new GenericData.Record(schema);
        row.put("account_id", 1L);
        row.put("account_number", "AE000000000000000009876");

        var out = run("ACCOUNTS", envelope(schema, null, row));

        var masked = (GenericRecord) out.get(0).get("after");
        assertEquals("****9876", masked.get("account_number").toString());
        assertNull(out.get(0).get("before"));
    }

    @Test
    void anUnknownRequiredNumberStopsTheAppRatherThanLeaking() {
        Schema schema = SchemaBuilder.record("Value").fields()
                .requiredLong("customer_id").requiredInt("score").endRecord();
        var row = new GenericData.Record(schema);
        row.put("customer_id", 1L);
        row.put("score", 5);

        Throwable error = assertThrows(RuntimeException.class,
                () -> run("CUSTOMERS", envelope(schema, null, row)));
        while (error.getCause() != null) {
            error = error.getCause();
        }
        assertEquals("Cannot mask required column CUSTOMERS.score", error.getMessage());
    }

    @Test
    void pseudonymMatchesTheBronzeImplementation() {
        // From banking_cdc.bronze.masking.pseudonym("Test Person é", b"k" * 32).
        assertEquals("acfc91a0f2ba03241be3b1b541464b4c205f66dc0cecc19ec7cc9bc2309fb286",
                new Masks(KEY).pseudonym("Test Person é"));
        assertNotEquals(new Masks(KEY).pseudonym("a"), new Masks("z".repeat(32)).pseudonym("a"));
    }

    @Test
    void shortOrOddValuesRevealNothing() {
        assertEquals("****", Masks.lastFour("1234567"));
        assertEquals("****5678", Masks.lastFour("12345678"));
        assertEquals("***", Masks.email("not-an-email"));
        assertEquals("***", Masks.email("@x.com"));
        // Text the database accepts must not survive in the kept suffix.
        assertEquals("***", Masks.email("jane@example.com (Jane Doe)"));
        assertEquals("***", Masks.email("jane@example.JaneDoeSmith"));
        assertEquals("****", Masks.lastFour("ask for Jane Doe"));
        // A suffix is shown only if it is on the fixed list, so it cannot carry a surname.
        assertEquals("***", Masks.email("a@Jane/Smith.Jones"));
        assertEquals("***", Masks.email("a@jane.jones"));
        assertEquals("j***@e***.ae", Masks.email("jane@example.co.ae"));
        assertEquals("j***@e***.COM", Masks.email("jane@example.COM"));
    }

    @Test
    void weakKeysAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> new Masks(null));
        assertThrows(IllegalArgumentException.class, () -> new Masks("short"));
        assertThrows(IllegalArgumentException.class,
                () -> new Masks("CHANGE_ME_generate_a_64_hex_char_key"));
    }
}
