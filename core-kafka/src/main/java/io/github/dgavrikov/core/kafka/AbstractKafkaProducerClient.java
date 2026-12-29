package io.github.dgavrikov.core.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.github.dgavrikov.core.kafka.exception.ProducerKafkaException;
import io.github.dgavrikov.core.masking.MaskingMarker;
import io.github.dgavrikov.core.service.logging.MaskingLog;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.event.Level;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Base template implementation of {@link KafkaProducer} built on top of Spring's {@link KafkaTemplate}.
 *
 * <p>Provides multi-topic fan-out (via semicolon-delimited topic strings), UTF-8 header encoding,
 * automatic sensitive header masking via {@link MaskingLog}, and unified exception wrapping
 * into {@link ProducerKafkaException}.</p>
 *
 * @param <K> the type of the message partition key.
 * @param <V> the type of the message payload.
 */
public abstract class AbstractKafkaProducerClient<K, V> implements KafkaProducer<K, V> {
    protected final Logger log;
    protected final KafkaTemplate<K, V> kafkaTemplate;

    /**
     * Constructs a new Kafka producer client with the specified template and logger.
     *
     * @param kafkaTemplate the Spring {@link KafkaTemplate} used to dispatch records.
     * @param log           the SLF4J {@link Logger} instance of the concrete subclass.
     */
    public AbstractKafkaProducerClient(
            KafkaTemplate<K, V> kafkaTemplate,
            Logger log
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.log = log;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Logs masked headers at {@link Level#DEBUG} before waiting for broker confirmation.</p>
     */
    @Override
    public void sendMessage(String topics, K recordKey, V messageObject, Map<String, String> header)
            throws ProducerKafkaException {
        innerSend(topics, recordKey, messageObject, header, false, Level.DEBUG);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Logs masked headers at {@link Level#DEBUG} and logs delivery errors asynchronously
     * without blocking the calling thread.</p>
     */
    @Override
    public void sendFastMessage(String topics, K recordKey, V messageObject, Map<String, String> header)
            throws ProducerKafkaException {
        innerSend(topics, recordKey, messageObject, header, true, Level.DEBUG);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendMessage(String topics, K recordKey, V messageObject, Map<String, String> header, Level logLevel) throws ProducerKafkaException, JsonProcessingException {
        innerSend(topics, recordKey, messageObject, header, false, logLevel);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendFastMessage(String topics, K recordKey, V messageObject, Map<String, String> header, Level logLevel) throws ProducerKafkaException, JsonProcessingException {
        innerSend(topics, recordKey, messageObject, header, true, logLevel);
    }

    private void innerSend(String topics,
                           K recordKey,
                           V messageObject,
                           Map<String, String> header,
                           boolean isFast,
                           Level logLevel)
            throws ProducerKafkaException {
        try {
            log.info("Sending message to system {}, topic: {}, key: {}", getSystemName(), topics, recordKey);

            if (log.isEnabledForLevel(logLevel)) {
                var logBuilder = log.makeLoggingEventBuilder(logLevel);

                MaskingLog.writeLog(logBuilder,
                        List.of(MaskingMarker.MASKING_HEADER),
                        header,
                        "headers:");
            }

            var topicArray = topics.split(";");
            List<CompletableFuture<SendResult<K, V>>> futures = new ArrayList<>(topicArray.length);

            for (var topic : topicArray) {
                var cleanTopic = topic.trim();

                var producerRecord = new ProducerRecord<>(cleanTopic, recordKey, messageObject);

                if (header != null) {
                    header.forEach((k, v) -> {
                        if (v != null)
                            producerRecord.headers().add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8)));
                    });
                }

                var future = kafkaTemplate.send(producerRecord);

                if (isFast) {
                    future.exceptionally(ex -> {
                        logErrorState(ex, cleanTopic, recordKey, header);
                        return null;
                    });
                } else {
                    futures.add(future);
                }
            }

            if (!isFast && !futures.isEmpty()) {
                try {
                    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
                    for (var topic : topicArray)
                        log.trace("Message successfully sent to topic {}, key: {}", topic, recordKey);
                } catch (Exception e) {
                    logErrorState(e, topics, recordKey, header);
                    throw new ProducerKafkaException("Error sending message to topics " + topics
                            + ", key: " + recordKey, e);
                }
            }

        } catch (RuntimeException e) {
            if (e instanceof ProducerKafkaException) throw e;
            throw new ProducerKafkaException(e.getLocalizedMessage(), e);
        }
    }

    private void logErrorState(Throwable e,
                               String topic,
                               K recordKey,
                               Map<String, String> headers) {
        if (!log.isErrorEnabled())
            return;
        var builderLog = log.atError();
        MaskingLog.writeLog(builderLog,
                List.of(MaskingMarker.MASKING_HEADER),
                headers,
                "Headers: ");
        log.error("Error sending message to topic {}, key: {}", topic, recordKey, e);

    }

    protected abstract String getSystemName();
}
