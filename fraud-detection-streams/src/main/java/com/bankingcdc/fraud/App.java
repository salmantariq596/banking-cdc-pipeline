package com.bankingcdc.fraud;

import com.bankingcdc.StreamsRunner;
import java.util.List;
import java.util.Map;

public final class App {

    private App() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();
        String registry = StreamsRunner.require(env, "SCHEMA_REGISTRY_URL");
        StreamsRunner.run(
                "fraud-detection",
                StreamsRunner.require(env, "KAFKA_BOOTSTRAP_SERVERS"),
                List.of(FraudTopology.ALERTS),
                FraudTopology.build(Rules.from(env), registry));
    }
}
