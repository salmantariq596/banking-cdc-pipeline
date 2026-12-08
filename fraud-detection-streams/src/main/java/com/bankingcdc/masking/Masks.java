package com.bankingcdc.masking;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The masking functions (ADR-0004). {@code pseudonym} gives the same value as
 * {@code banking_cdc.bronze.masking.pseudonym}, so the stream and the lake still join.
 */
final class Masks {

    private static final int MIN_KEY_BYTES = 32;
    private static final String ALGORITHM = "HmacSHA256";
    /**
     * Captures the only parts of an address that may be shown: two single characters and a suffix
     * from a fixed list, so no free text from the source can survive.
     */
    private static final Pattern EMAIL = Pattern.compile(
            "([a-z0-9])[a-z0-9._%+-]*@([a-z0-9])[a-z0-9.-]*(\\.(?:com|net|org|edu|gov|ae|sa|qa|kw|bh|om|pk|in|uk))",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern ENDS_IN_DIGITS = Pattern.compile("[0-9]{4}$");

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

    /** {@code ****1234}. Shows nothing for a short value or one that does not end in four digits. */
    static String lastFour(String value) {
        return value.length() >= 8 && ENDS_IN_DIGITS.matcher(value).find()
                ? "****" + value.substring(value.length() - 4)
                : "****";
    }

    /**
     * {@code jane@example.com} becomes {@code j***@e***.com}. Anything that is not a plain address
     * is hidden whole, because the source only checks the loose shape.
     */
    static String email(String value) {
        var match = EMAIL.matcher(value);
        return match.matches()
                ? match.group(1) + "***@" + match.group(2) + "***" + match.group(3)
                : "***";
    }
}
