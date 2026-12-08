package com.bankingcdc.fraud;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

/**
 * State for one account: a running mean and variance of amounts (Welford) over all history, and
 * recent transactions for the 1 h, 24 h and 7 d windows. Decimal arithmetic only.
 */
final class AccountActivity {

    private static final MathContext MATH = MathContext.DECIMAL128;
    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final long DAY = Duration.ofDays(1).toMillis();
    private static final long WEEK = Duration.ofDays(7).toMillis();
    /** The longest window plus the topic retention, which bounds how late an event can arrive. */
    private static final long KEEP = 2 * WEEK;
    /** Bounds the stored value for a very busy account; counts stop rising beyond it. */
    static final int MAX_RECENT = 10_000;

    private record Seen(long id, long timeMillis) {}

    /** What one transaction looked like against the account at that moment. */
    record Assessment(int count1h, int count24h, int count7d, BigDecimal zScore) {}

    private long count;
    private BigDecimal mean = BigDecimal.ZERO;
    private BigDecimal m2 = BigDecimal.ZERO;
    private final List<Seen> recent = new ArrayList<>(); // in arrival order
    private long newest = Long.MIN_VALUE;

    /**
     * Adds the transaction and describes it, or returns null if it was already counted (Debezium
     * delivers at least once). The z-score compares with history before this transaction and is
     * null when there is too little history or no variation.
     */
    Assessment add(Transaction t, int minHistory) {
        if (recent.stream().anyMatch(s -> s.id() == t.id())) {
            return null;
        }
        BigDecimal zScore = zScore(t.amount(), minHistory);

        count++;
        BigDecimal delta = t.amount().subtract(mean);
        mean = mean.add(delta.divide(BigDecimal.valueOf(count), MATH), MATH);
        m2 = m2.add(delta.multiply(t.amount().subtract(mean), MATH), MATH);

        recent.add(new Seen(t.id(), t.timeMillis()));
        newest = Math.max(newest, t.timeMillis());
        long[] times = recent.stream().mapToLong(Seen::timeMillis).sorted().toArray();
        var assessment = new Assessment(
                busiest(times, t.timeMillis(), HOUR),
                busiest(times, t.timeMillis(), DAY),
                busiest(times, t.timeMillis(), WEEK),
                zScore);
        recent.removeIf(s -> s.timeMillis() <= newest - KEEP);
        if (recent.size() > MAX_RECENT) {
            recent.remove(0); // the earliest arrival, so a late burst is still counted
        }
        return assessment;
    }

    private BigDecimal zScore(BigDecimal amount, int minHistory) {
        if (count < Math.max(minHistory, 2)) {
            return null;
        }
        BigDecimal deviation = m2.divide(BigDecimal.valueOf(count - 1), MATH).sqrt(MATH);
        if (deviation.signum() == 0) {
            return null;
        }
        return amount.subtract(mean).divide(deviation, MATH);
    }

    /**
     * The most transactions in any window ({@code end - length}, {@code end}] that contains
     * {@code time}. Looking only backwards from {@code time} would miss a burst whose events arrive
     * out of order. One pass: both ends of the window only move forward.
     */
    private static int busiest(long[] times, long time, long length) {
        int most = 0;
        int first = 0;
        for (int last = 0; last < times.length; last++) {
            long end = times[last];
            if (end >= time + length) {
                break;
            }
            while (times[first] <= end - length) {
                first++;
            }
            if (end >= time) {
                most = Math.max(most, last - first + 1);
            }
        }
        return most;
    }

    static Serde<AccountActivity> serde() {
        return Serdes.serdeFrom((topic, a) -> a == null ? null : a.toBytes(),
                (topic, data) -> data == null ? null : fromBytes(data));
    }

    private byte[] toBytes() {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeLong(count);
            out.writeUTF(mean.toString());
            out.writeUTF(m2.toString());
            out.writeLong(newest);
            out.writeInt(recent.size());
            for (Seen s : recent) {
                out.writeLong(s.id());
                out.writeLong(s.timeMillis());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    private static AccountActivity fromBytes(byte[] data) {
        var activity = new AccountActivity();
        try (var in = new DataInputStream(new ByteArrayInputStream(data))) {
            activity.count = in.readLong();
            activity.mean = new BigDecimal(in.readUTF());
            activity.m2 = new BigDecimal(in.readUTF());
            activity.newest = in.readLong();
            for (int i = in.readInt(); i > 0; i--) {
                activity.recent.add(new Seen(in.readLong(), in.readLong()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return activity;
    }
}
