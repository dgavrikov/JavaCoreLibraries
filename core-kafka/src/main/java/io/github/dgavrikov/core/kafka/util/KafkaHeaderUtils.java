package io.github.dgavrikov.core.kafka.util;

import lombok.experimental.UtilityClass;
import org.apache.kafka.common.header.Headers;
import org.jetbrains.annotations.NotNull;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Utility methods for extracting and converting Apache Kafka record headers.
 */
@UtilityClass
public class KafkaHeaderUtils {

    /**
     * Converts raw Kafka {@link Headers} into a mutable {@link Map} by decoding header values as UTF-8 strings.
     *
     * <p>If multiple headers share the same key, the last occurrence overwrites earlier ones.</p>
     *
     * @param header the Kafka record {@link Headers} container; must not be {@code null}.
     * @return a map of header keys to UTF-8 decoded string values.
     */
    public static Map<String, String> extractHeaders(@NotNull Headers header) {
        Map<String, String> metaData = new HashMap<>();
        header.forEach(h -> metaData.put(h.key(), h.value() != null ? new String(h.value(), StandardCharsets.UTF_8) : null));
        return metaData;
    }
}
