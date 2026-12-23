package io.github.dgavrikov.core.utils;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class TraceInfoParserTest {
    private static final String VALID_TRACE_ID_128 = "0af7651916cd43dd8448eb211c80319c";
    private static final String VALID_TRACE_ID_64 = "8448eb211c80319c";
    private static final String VALID_SPAN_ID = "b7ad6b7169203331";
    private static final String VALID_PARENT_ID = "00f067aa0ba902b7";

    @ParameterizedTest(name = "Valid W3C traceparent pass-through: {0}")
    @ValueSource(strings = {
            "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-01",
            "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-00",
            "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-ff"
    })
    @DisplayName("Should return native W3C traceparent as-is (same instance / zero-allocation)")
    void shouldPassThroughValidW3C(String w3cHeader) {
        assertTrue(TraceInfoParser.isValidW3C(w3cHeader));
        assertSame(w3cHeader, TraceInfoParser.parseTraceParent(w3cHeader));
    }

    @ParameterizedTest(name = "Legacy conversion: {0} -> {1}")
    @CsvSource({
            // 3-component legacy (128-bit traceId)
            VALID_TRACE_ID_128 + ":" + VALID_SPAN_ID + ":" + VALID_PARENT_ID + ", 00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-01",
            // 2-component legacy (128-bit traceId)
            VALID_TRACE_ID_128 + ":" + VALID_SPAN_ID + ", 00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-01",
            // 3-component legacy (64-bit traceId -> left-padded with 16 zeros)
            VALID_TRACE_ID_64 + ":" + VALID_SPAN_ID + ":" + VALID_PARENT_ID + ", 00-0000000000000000" + VALID_TRACE_ID_64 + "-" + VALID_SPAN_ID + "-01",
            // 2-component legacy (64-bit traceId -> left-padded with 16 zeros)
            VALID_TRACE_ID_64 + ":" + VALID_SPAN_ID + ", 00-0000000000000000" + VALID_TRACE_ID_64 + "-" + VALID_SPAN_ID + "-01"
    })
    @DisplayName("Should convert valid legacy colon-delimited formats to W3C traceparent")
    void shouldConvertValidLegacyFormats(String legacyInput, String expectedW3C) {
        assertFalse(TraceInfoParser.isValidW3C(legacyInput));
        assertEquals(expectedW3C, TraceInfoParser.parseTraceParent(legacyInput));
    }

    @ParameterizedTest(name = "Invalid input: {0}")
    @NullAndEmptySource
    @ValueSource(strings = {
            "   ",
            "invalid-garbage-string",
            // W3C invalid version
            "01-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-01",
            "ff-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-01",
            // W3C invalid length / delimiters
            "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-1",
            "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-010",
            "00_" + VALID_TRACE_ID_128 + "_" + VALID_SPAN_ID + "_01",
            // W3C uppercase hex (forbidden by W3C spec)
            "00-0AF7651916CD43DD8448EB211C80319C-" + VALID_SPAN_ID + "-01",
            "00-" + VALID_TRACE_ID_128 + "-B7AD6B7169203331-01",
            "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-0F",
            // W3C non-hex chars
            "00-0af7651916cd43dd8448eb211c80319g-" + VALID_SPAN_ID + "-01",
            // W3C all-zeros traceId or spanId (forbidden by W3C spec)
            "00-00000000000000000000000000000000-" + VALID_SPAN_ID + "-01",
            "00-" + VALID_TRACE_ID_128 + "-0000000000000000-01",
            // Legacy invalid lengths & missing segments
            VALID_TRACE_ID_128 + ":",
            ":" + VALID_SPAN_ID,
            "1234:" + VALID_SPAN_ID,
            VALID_TRACE_ID_128 + ":1234",
            // Legacy uppercase & all-zeros
            "0AF7651916CD43DD8448EB211C80319C:" + VALID_SPAN_ID,
            "00000000000000000000000000000000:" + VALID_SPAN_ID,
            VALID_TRACE_ID_128 + ":0000000000000000"
    })
    @DisplayName("Should reject malformed, uppercase, or all-zero inputs")
    void shouldRejectInvalidInputs(String invalidInput) {
        assertFalse(TraceInfoParser.isValidW3C(invalidInput));
        assertNull(TraceInfoParser.parseTraceParent(invalidInput));
    }

    @Test
    @DisplayName("Deprecated methods should preserve backward compatibility")
    @SuppressWarnings("deprecation")
    void shouldSupportDeprecatedMethods() {
        String w3c = "00-" + VALID_TRACE_ID_128 + "-" + VALID_SPAN_ID + "-01";
        String legacy = VALID_TRACE_ID_128 + ":" + VALID_SPAN_ID + ":" + VALID_PARENT_ID;

        assertEquals(w3c, TraceInfoParser.traceParent(w3c));
        assertEquals(w3c, TraceInfoParser.traceParent(legacy));
        assertTrue(TraceInfoParser.isValid(w3c));
        assertTrue(TraceInfoParser.isValid(legacy));
        assertFalse(TraceInfoParser.isValid("broken"));
    }
}