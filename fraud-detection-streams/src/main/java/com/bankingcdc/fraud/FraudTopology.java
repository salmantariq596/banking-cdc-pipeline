package com.bankingcdc.fraud;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.state.Stores;

final class FraudTopology {

    static final String SOURCE = "banking.BankingDB.dbo.TRANSACTIONS";
    static final String ALERTS = "banking.fraud.alerts";

    private FraudTopology() {}

    static Topology build(Rules rules, String registryUrl) {
        var avro = new GenericAvroSerde();
        avro.configure(Map.of("schema.registry.url", registryUrl), false);

        var builder = new StreamsBuilder();
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(FraudProcessor.STORE),
                Serdes.Long(),
                AccountActivity.serde()));

        ProcessorSupplier<Long, Transaction, Long, GenericRecord> detector =
                () -> new FraudProcessor(rules);

        // The source is keyed by transaction_id; rules need every event of an account together.
        builder.stream(SOURCE, Consumed.with(Serdes.ByteArray(), avro))
                .mapValues(Transaction::fromEnvelope)
                .filter((key, t) -> t != null)
                .selectKey((key, t) -> t.accountId())
                .repartition(Repartitioned.with(Serdes.Long(), Transaction.serde())
                        .withName("by-account"))
                .process(detector, FraudProcessor.STORE)
                .to(ALERTS, Produced.with(Serdes.Long(), avro));
        return builder.build();
    }
}
