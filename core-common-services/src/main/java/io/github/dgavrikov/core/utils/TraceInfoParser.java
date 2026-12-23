package io.github.dgavrikov.core.utils;

import lombok.experimental.UtilityClass;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * High-performance, zero-allocation utility for parsing internal tracing context strings
 * and transforming them into standard W3C Trace Context formats.
 *
 * <p>Optimized for critical transaction processing paths by eliminating regular expressions
 * and intermediate string array allocations (e.g., avoiding {@code String.split()}).</p>
 */
@UtilityClass
public class TraceInfoParser {
    private static final char COLON = ':';
    private static final char HYPHEN = '-';
    private static final int W3C_LENGTH = 55; // 2 (ver) + 1 + 32 (traceId) + 1 + 16 (spanId) + 1 + 2 (flags)

    /**
     * Parses and normalizes tracing context into a valid W3C {@code traceparent} string.
     * Supports both native W3C format ({@code 00-traceId-spanId-flags}) and legacy colon-delimited
     * formats ({@code traceId:spanId:parentId} or {@code traceId:spanId}).
     *
     * @param traceInfo raw serialized tracing context string, may be {@code null} or empty.
     * @return valid W3C {@code traceparent} string, or {@code null} if input is null, empty, or malformed.
     */
    @Nullable
    public static String parseTraceParent(@Nullable String traceInfo) {
        if (traceInfo == null || traceInfo.isEmpty()) {
            return null;
        }

        // 1. Fast-path: нативный W3C traceparent (00-<32 hex>-<16 hex>-<2 hex>) — zero-allocation
        if (isValidW3C(traceInfo)) {
            return traceInfo;
        }

        // 2. Fallback: legacy формат traceId:spanId[:parentId]
        return convertLegacyToW3C(traceInfo);
    }

    /**
     * Checks if the string is a structurally valid W3C {@code traceparent} header (version 00).
     */
    public static boolean isValidW3C(@Nullable String value) {
        if (value == null || value.length() != W3C_LENGTH) {
            return false;
        }
        if (value.charAt(0) != '0' || value.charAt(1) != '0'
                || value.charAt(2) != HYPHEN
                || value.charAt(35) != HYPHEN
                || value.charAt(52) != HYPHEN) {
            return false;
        }
        // trace-flags (позиции 53..54) — два lower-case hex символа
        if (isNotLowerHex(value.charAt(53)) || isNotLowerHex(value.charAt(54))) {
            return false;
        }
        // trace-id (3..35) и parent-id (36..52) должны быть lower-case hex и не состоять из одних нулей
        return isNonZeroLowerHex(value, 3, 35) && isNonZeroLowerHex(value, 36, 52);
    }

    @Nullable
    private static String convertLegacyToW3C(@NotNull String traceInfo) {
        int firstColon = traceInfo.indexOf(COLON);
        if (firstColon != 32 && firstColon != 16) {
            return null;
        }

        int secondColon = traceInfo.indexOf(COLON, firstColon + 1);
        int spanEnd = (secondColon > 0) ? secondColon : traceInfo.length();

        if (spanEnd - (firstColon + 1) != 16) {
            return null;
        }
        if (!isNonZeroLowerHex(traceInfo, 0, firstColon)
                || !isNonZeroLowerHex(traceInfo, firstColon + 1, spanEnd)) {
            return null;
        }

        String traceId = traceInfo.substring(0, firstColon);
        String spanId = traceInfo.substring(firstColon + 1, spanEnd);

        // Если прилетел 64-bit traceId (16 hex), добиваем нулями слева до 128-bit по стандарту W3C
        if (firstColon == 16) {
            traceId = "0000000000000000" + traceId;
        }

        return "00-" + traceId + "-" + spanId + "-01";
    }

    private static boolean isNonZeroLowerHex(String s, int start, int end) {
        boolean allZeros = true;
        for (int i = start; i < end; i++) {
            char c = s.charAt(i);
            if (isNotLowerHex(c)) {
                return false;
            }
            if (c != '0') {
                allZeros = false;
            }
        }
        return !allZeros;
    }

    private static boolean isNotLowerHex(char c) {
        return (c < '0' || c > '9') && (c < 'a' || c > 'f');
    }

    // =========================================================================
    // LEGACY API
    // =========================================================================

    /**
     * @deprecated Use {@link #parseTraceParent(String)} instead.
     */
    @Deprecated(since = "3.5.12", forRemoval = true)
    @Nullable
    public static String traceParent(@Nullable String traceInfo) {
        return parseTraceParent(traceInfo);
    }

    /**
     * @deprecated Use {@link #isValidW3C(String)} or {@link #parseTraceParent(String)} instead.
     */
    @Deprecated(since = "3.5.12", forRemoval = true)
    public static boolean isValid(@Nullable String traceInfo) {
        return parseTraceParent(traceInfo) != null;
    }
}
