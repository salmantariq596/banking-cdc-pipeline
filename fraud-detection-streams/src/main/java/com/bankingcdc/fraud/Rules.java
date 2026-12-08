package com.bankingcdc.fraud;

import java.math.BigDecimal;
import java.util.Map;

/** The only place rule thresholds are defined (design review B16, ADR-0007). */
public record Rules(int velocityMaxPerHour, BigDecimal anomalySigmas, int anomalyMinHistory) {

    public static Rules from(Map<String, String> env) {
        return new Rules(
                Integer.parseInt(env.getOrDefault("FRAUD_VELOCITY_MAX_PER_HOUR", "5")),
                new BigDecimal(env.getOrDefault("FRAUD_ANOMALY_SIGMAS", "3")),
                Integer.parseInt(env.getOrDefault("FRAUD_ANOMALY_MIN_HISTORY", "10")));
    }
}
