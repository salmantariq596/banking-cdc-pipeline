package com.bankingcdc.fraud;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FraudTopologyTest {

    private static final String REGISTRY = "mock://fraud-test";
    private static final long START = Instant.parse("2026-12-08T10:00:00Z").toEpochMilli();
    private static final long MINUTE = Duration.ofMinutes(1).toMillis();

    private static final Schema ROW = new Schema.Parser().parse("""
            {"type":"record","name":"Value","fields":[
              {"name":"transaction_id","type":"long"},
              {"name":"account_id","type":"long"},
              {"name":"transaction_type","type":"string"},
              {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":19,"scale":4}},
              {"name":"transaction_date","type":"long"}]}""");
    private static final Schema ENVELOPE = Schema.createRecord("Envelope", null, "test", false, List.of(
            new Schema.Field("op", Schema.create(Schema.Type.STRING)),
            new Schema.Field("after", ROW)));

    private TopologyTestDriver driver;
    private TestInputTopic<byte[], GenericRecord> input;
    private TestOutputTopic<Long, GenericRecord> alerts;

    @BeforeEach
    void start() {
        var avro = new GenericAvroSerde();
        avro.configure(Map.of("schema.registry.url", REGISTRY), false);
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        var rules = Rules.from(Map.of());
        driver = new TopologyTestDriver(FraudTopology.build(rules, REGISTRY), props);
        input = driver.createInputTopic(FraudTopology.SOURCE,
                Serdes.ByteArray().serializer(), avro.serializer());
        alerts = driver.createOutputTopic(FraudTopology.ALERTS,
                Serdes.Long().deserializer(), avro.deserializer());
    }

    @AfterEach
    void stop() {
        driver.close();
        MockSchemaRegistry.dropScope("fraud-test");
    }

    private void send(String op, long id, long account, String type, String amount, long time) {
        var row = new GenericData.Record(ROW);
        row.put("transaction_id", id);
        row.put("account_id", account);
        row.put("transaction_type", type);
        row.put("amount", ByteBuffer.wrap(
                new BigDecimal(amount).setScale(4).unscaledValue().toByteArray()));
        row.put("transaction_date", time);
        var envelope = new GenericData.Record(ENVELOPE);
        envelope.put("op", op);
        envelope.put("after", row);
        input.pipeInput(new byte[] {1}, envelope);
    }

    private void withdraw(long id, String amount, long time) {
        send("c", id, 7, "WITHDRAWAL", "-" + amount, time);
    }

    private List<GenericRecord> raised() {
        return alerts.readValuesToList();
    }

    @Test
    void sixthTransactionWithinAnHourRaisesVelocity() {
        for (int i = 1; i <= 5; i++) {
            withdraw(i, "10", START + i * MINUTE);
        }
        assertTrue(raised().isEmpty());

        withdraw(6, "10", START + 6 * MINUTE);

        var found = raised();
        assertEquals(1, found.size());
        assertEquals("VELOCITY", found.get(0).get("rule_name").toString());
        assertEquals(6L, found.get(0).get("transaction_id"));
        assertEquals(7L, found.get(0).get("account_id"));
        assertEquals(60, found.get(0).get("risk_score"));
        assertEquals(6, found.get(0).get("count_1h"));
    }

    @Test
    void aBurstDeliveredOutOfOrderStillRaisesVelocity() {
        // Source partitions are by transaction_id, so one account's events can overtake each other.
        for (long i : new long[] {1, 2, 3, 4, 6, 5}) {
            withdraw(i, "10", START + i * MINUTE);
        }

        var found = raised();
        assertEquals(1, found.size());
        assertEquals(5L, found.get(0).get("transaction_id")); // the one that completed the burst
        assertEquals(6, found.get(0).get("count_1h"));
        assertEquals(6, found.get(0).get("count_24h"));
    }

    @Test
    void aLateBurstIsStillCountedAfterAMuchNewerEvent() {
        // During a replay one source partition can run days ahead of another.
        withdraw(100, "10", START + Duration.ofDays(8).toMillis());
        for (int i = 1; i <= 6; i++) {
            withdraw(i, "10", START + i * MINUTE);
        }

        var found = raised();
        assertEquals(1, found.size());
        assertEquals(6, found.get(0).get("count_1h"));
    }

    @Test
    void transactionsAnHourApartDoNotCountTogether() {
        for (int i = 1; i <= 12; i++) {
            withdraw(i, "10", START + i * 15 * MINUTE); // four per hour
        }
        assertTrue(raised().isEmpty());
    }

    @Test
    void redeliveredIncomingAndReversalEventsAreNotCounted() {
        for (int i = 1; i <= 5; i++) {
            withdraw(i, "10", START + i * MINUTE);
        }
        withdraw(5, "10", START + 5 * MINUTE); // redelivery
        send("c", 100, 7, "TRANSFER_CR", "10", START + 6 * MINUTE);
        send("c", 101, 7, "REVERSAL", "10", START + 6 * MINUTE);
        send("u", 102, 7, "WITHDRAWAL", "-10", START + 6 * MINUTE);

        assertTrue(raised().isEmpty());
    }

    @Test
    void snapshotRowsBuildHistoryWithoutAlerting() {
        for (int i = 1; i <= 8; i++) {
            send("r", i, 7, "WITHDRAWAL", "-10", START + i * MINUTE);
        }
        assertTrue(raised().isEmpty());

        withdraw(9, "10", START + 9 * MINUTE);

        assertEquals(9, raised().get(0).get("count_1h"));
    }

    @Test
    void amountFarAboveAccountHistoryRaisesAnomaly() {
        long day = Duration.ofDays(1).toMillis();
        for (int i = 1; i <= 10; i++) {
            withdraw(i, i % 2 == 0 ? "90" : "110", START + i * day);
        }
        withdraw(11, "130", START + 11 * day); // under 3 deviations
        assertTrue(raised().isEmpty());

        withdraw(12, "500", START + 12 * day);

        var found = raised();
        assertEquals(1, found.size());
        assertEquals("ANOMALY", found.get(0).get("rule_name").toString());
        assertTrue((Double) found.get(0).get("z_score") > 3.0);
        assertEquals(100, found.get(0).get("risk_score"));
        assertEquals(1, found.get(0).get("count_1h"));
        assertEquals(7, found.get(0).get("count_7d"));
    }

    @Test
    void shortOrConstantHistoryNeverRaisesAnomaly() {
        long day = Duration.ofDays(1).toMillis();
        for (int i = 1; i <= 10; i++) {
            withdraw(i, "100", START + i * day);
        }
        withdraw(11, "5000", START + 11 * day); // no variation to measure against
        send("c", 12, 8, "WITHDRAWAL", "-5000", START); // first ever for this account

        assertTrue(raised().isEmpty());
    }

    @Test
    void windowCountsMatchABruteForceCountInAnyArrivalOrder() {
        var random = new Random(7);
        var activity = new AccountActivity();
        var times = new ArrayList<Long>();
        for (int id = 1; id <= 400; id++) {
            long time = START + random.nextInt(600) * 10 * MINUTE; // about four days, with ties
            times.add(time);

            var seen = activity.add(new Transaction(id, 7, BigDecimal.ONE, time, true), 10);

            assertEquals(busiest(times, time, 60 * MINUTE), seen.count1h());
            assertEquals(busiest(times, time, 24 * 60 * MINUTE), seen.count24h());
            assertEquals(busiest(times, time, 7 * 24 * 60 * MINUTE), seen.count7d());
        }
    }

    private static int busiest(List<Long> times, long time, long length) {
        return times.stream()
                .filter(end -> end >= time && end < time + length)
                .mapToInt(end -> (int) times.stream().filter(x -> x > end - length && x <= end).count())
                .max()
                .orElse(0);
    }

    @Test
    void aLateBurstIsCountedEvenWhenTheAccountIsAtCapacity() {
        var activity = new AccountActivity();
        long later = START + Duration.ofDays(1).toMillis();
        for (int id = 1; id <= AccountActivity.MAX_RECENT; id++) {
            activity.add(new Transaction(id, 7, BigDecimal.ONE, later + id, true), 10);
        }

        AccountActivity.Assessment seen = null;
        for (int i = 1; i <= 6; i++) {
            seen = activity.add(
                    new Transaction(100_000 + i, 7, BigDecimal.ONE, START + i * MINUTE, true), 10);
        }

        assertEquals(6, seen.count1h());
    }

    @Test
    void activitySurvivesTheStateStoreRoundTrip() {
        var activity = new AccountActivity();
        activity.add(new Transaction(1, 7, new BigDecimal("12.3400"), START, true), 10);
        var serde = AccountActivity.serde();

        var copy = serde.deserializer().deserialize("t", serde.serializer().serialize("t", activity));

        assertEquals(null, copy.add(new Transaction(1, 7, BigDecimal.ONE, START, true), 10));
        assertEquals(2, copy.add(new Transaction(2, 7, BigDecimal.ONE, START, true), 10).count1h());
    }
}
