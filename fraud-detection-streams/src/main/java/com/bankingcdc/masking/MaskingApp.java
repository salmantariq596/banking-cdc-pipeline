package com.bankingcdc.masking;

import com.bankingcdc.StreamsRunner;
import java.util.Map;

public final class MaskingApp {

    private MaskingApp() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();
        var masks = new Masks(env.get("PII_HMAC_KEY")); // fail before reading anything
        String registry = StreamsRunner.require(env, "SCHEMA_REGISTRY_URL");
        StreamsRunner.run(
                "pii-masking",
                StreamsRunner.require(env, "KAFKA_BOOTSTRAP_SERVERS"),
                MaskingTopology.TABLES.stream().map(t -> MaskingTopology.PREFIX + t).toList(),
                MaskingTopology.build(masks, registry));
    }
}
