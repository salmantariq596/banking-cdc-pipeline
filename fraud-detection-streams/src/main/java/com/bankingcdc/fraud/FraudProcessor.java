package com.bankingcdc.fraud;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

/** Applies the rules to transactions keyed by account and forwards one record per alert. */
final class FraudProcessor implements Processor<Long, Transaction, Long, GenericRecord> {

    static final String STORE = "account-activity";
    private static final Schema ALERT = loadSchema();

    private final Rules rules;
    private ProcessorContext<Long, GenericRecord> context;
    private KeyValueStore<Long, AccountActivity> store;

    FraudProcessor(Rules rules) {
        this.rules = rules;
    }

    @Override
    public void init(ProcessorContext<Long, GenericRecord> context) {
        this.context = context;
        this.store = context.getStateStore(STORE);
    }

    @Override
    public void process(Record<Long, Transaction> record) {
        Transaction t = record.value();
        AccountActivity activity = store.get(t.accountId());
        if (activity == null) {
            activity = new AccountActivity();
        }
        var seen = activity.add(t, rules.anomalyMinHistory());
        if (seen == null) {
            return;
        }
        store.put(t.accountId(), activity);
        if (!t.live()) {
            return;
        }
        if (seen.count1h() > rules.velocityMaxPerHour()) {
            // 60 for the first transaction over the limit, 10 more for each one after it.
            int score = 50 + 10 * (seen.count1h() - rules.velocityMaxPerHour());
            forward(record, "VELOCITY", score, seen, null);
        }
        BigDecimal z = seen.zScore();
        if (z != null && z.compareTo(rules.anomalySigmas()) > 0) {
            // 50 at the threshold, 10 more for each further standard deviation.
            int score = 50 + 10 * z.subtract(rules.anomalySigmas()).min(BigDecimal.TEN).intValue();
            forward(record, "ANOMALY", score, seen, z);
        }
    }

    private void forward(Record<Long, Transaction> record, String rule, int score,
            AccountActivity.Assessment seen, BigDecimal z) {
        Transaction t = record.value();
        var alert = new GenericData.Record(ALERT);
        alert.put("account_id", t.accountId());
        alert.put("transaction_id", t.id());
        alert.put("rule_name", rule);
        alert.put("risk_score", Math.min(score, 100));
        alert.put("timestamp", t.timeMillis());
        alert.put("count_1h", seen.count1h());
        alert.put("count_24h", seen.count24h());
        alert.put("count_7d", seen.count7d());
        alert.put("z_score", z == null ? null : z.doubleValue()); // a ratio, not money
        context.forward(new Record<Long, GenericRecord>(t.accountId(), alert, record.timestamp()));
    }

    private static Schema loadSchema() {
        try (InputStream in = FraudProcessor.class.getResourceAsStream("/fraud-alert.avsc")) {
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
