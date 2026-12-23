package io.github.dgavrikov.core.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Contract for batch consumption of Kafka records with explicit manual offset acknowledgment.
 *
 * @param <V> the type of the deserialized message values in the batch.
 */
public interface KafkaConsumerBatch <V>{

    /**
     * Processes a batch of fetched Kafka records and commits offsets via {@link Acknowledgment}.
     *
     * @param records the batch of polled {@link ConsumerRecords}.
     * @param ack     the manual {@link Acknowledgment} handle for committing batch offsets upon successful processing.
     */
    void consumerRecords(ConsumerRecords<?, V> records, Acknowledgment ack);
}
