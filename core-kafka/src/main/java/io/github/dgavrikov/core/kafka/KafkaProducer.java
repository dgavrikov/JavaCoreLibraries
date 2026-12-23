package io.github.dgavrikov.core.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.github.dgavrikov.core.kafka.exception.ProducerKafkaException;
import org.slf4j.event.Level;

import java.util.Map;

/**
 * Contract for publishing messages to Apache Kafka topics with support for
 * synchronous confirmation, fire-and-forget delivery, and custom headers.
 *
 * @param <K> the type of the message partition key.
 * @param <V> the type of the message payload.
 */
public interface KafkaProducer<K, V> {

    /**
     * Synchronously publishes a message to one or more semicolon-separated Kafka topics
     * and blocks until broker acknowledgments are received for all target topics.
     *
     * @param topics        semicolon-delimited list of target Kafka topic names (e.g. {@code "topic-a;topic-b"}).
     * @param recordKey     the partition key for routing the record; may be {@code null}.
     * @param messageObject the message payload to serialize and send.
     * @param header        key-value map of custom Kafka record headers; entries with {@code null} values are ignored.
     * @throws ProducerKafkaException  if message delivery fails or is interrupted.
     * @throws JsonProcessingException if payload serialization fails.
     */
    void sendMessage(String topics,
                     K recordKey,
                     V messageObject,
                     Map<String, String> header) throws ProducerKafkaException, JsonProcessingException;

    /**
     * Asynchronously publishes a message to one or more semicolon-separated Kafka topics
     * in fire-and-forget mode without waiting for broker acknowledgment.
     *
     * @param topics        semicolon-delimited list of target Kafka topic names (e.g. {@code "topic-a;topic-b"}).
     * @param recordKey     the partition key for routing the record; may be {@code null}.
     * @param messageObject the message payload to serialize and send.
     * @param header        key-value map of custom Kafka record headers; entries with {@code null} values are ignored.
     * @throws ProducerKafkaException  if record construction or immediate dispatch fails.
     * @throws JsonProcessingException if payload serialization fails.
     */
    void sendFastMessage(String topics,
                         K recordKey,
                         V messageObject,
                         Map<String, String> header) throws ProducerKafkaException, JsonProcessingException;

    /**
     * Synchronously publishes a message to one or more semicolon-separated Kafka topics
     * with a configurable logging level for masked headers.
     *
     * @param topics        semicolon-delimited list of target Kafka topic names (e.g. {@code "topic-a;topic-b"}).
     * @param recordKey     the partition key for routing the record; may be {@code null}.
     * @param messageObject the message payload to serialize and send.
     * @param header        key-value map of custom Kafka record headers; entries with {@code null} values are ignored.
     * @param logLevel      the SLF4J {@link Level} used to log masked record headers.
     * @throws ProducerKafkaException  if message delivery fails or is interrupted.
     * @throws JsonProcessingException if payload serialization fails.
     */
    void sendMessage(String topics,
                     K recordKey,
                     V messageObject,
                     Map<String, String> header,
                     Level logLevel) throws ProducerKafkaException, JsonProcessingException;

    /**
     * Asynchronously publishes a message to one or more semicolon-separated Kafka topics
     * in fire-and-forget mode with a configurable logging level for masked headers.
     *
     * @param topics        semicolon-delimited list of target Kafka topic names (e.g. {@code "topic-a;topic-b"}).
     * @param recordKey     the partition key for routing the record; may be {@code null}.
     * @param messageObject the message payload to serialize and send.
     * @param header        key-value map of custom Kafka record headers; entries with {@code null} values are ignored.
     * @param logLevel      the SLF4J {@link Level} used to log masked record headers.
     * @throws ProducerKafkaException  if record construction or immediate dispatch fails.
     * @throws JsonProcessingException if payload serialization fails.
     */
    void sendFastMessage(String topics,
                         K recordKey,
                         V messageObject,
                         Map<String, String> header,
                         Level logLevel) throws ProducerKafkaException, JsonProcessingException;
}