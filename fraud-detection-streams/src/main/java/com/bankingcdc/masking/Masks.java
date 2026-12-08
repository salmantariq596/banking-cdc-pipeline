package com.bankingcdc.masking;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The masking functions (ADR-0004). {@code pseudonym} gives the same value as
 * {@code banking_cdc.bronze.masking.pseudonym}, so the stream and the lake still join.
 */
final class Masks {

    private static final int MIN_KEY_BYTES = 32;
    private static final String ALGORITHM = "HmacSHA256";

    private final SecretKeySpec key;

    /** Refuses a short key and the public placeholder from {@code .env.example}. */
    Masks(String secret) {
        if (secret == null || secret.startsWith("CHANGE_ME")
                || secret.getBytes(StandardCharsets.UTF_8).length < MIN_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "PII_HMAC_KEY must be a secret of at least " + MIN_KEY_BYTES + " characters");
        }
        this.key = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), ALGORITHM);
    }

    /** Keyed HMAC-SHA256 in hex: equal values stay equal and cannot be reversed without the key. */
    String pseudonym(String value) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(key);
            return HexFormat.of().formatHex(mac.doFinal(value.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    /** {@code ****1234}. A value under eight characters shows nothing: four would be most of it. */
    static String lastFour(String value) {
        return value.length() >= 8 ? "****" + value.substring(value.length() - 4) : "****";
    }

    /** {@code jane@example.com} becomes {@code j***@e***.com}. */
    static String email(String value) {
        int at = value.indexOf('@');
        int dot = value.lastIndexOf('.');
        if (at < 1 || dot < at + 2) {
            return "***";
        }
        return value.charAt(0) + "***@" + value.charAt(at + 1) + "***" + value.substring(dot);
    }
}
