package io.github.dgavrikov.core.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Contract for consuming Kafka records with explicit manual offset acknowledgment.
 *
 * @param <V> the type of the deserialized message value.
 */
public interface KafkaConsumer<V> {

    /**
     * Processes fetched Kafka records and commits offsets via {@link Acknowledgment}.
     *
     * @param record the polled {@link ConsumerRecords} container.
     * @param ack    the manual {@link Acknowledgment} handle for committing offsets upon successful processing.
     */
    void consumerRecord(ConsumerRecords<?, V> record, Acknowledgment ack);
}
