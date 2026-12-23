package io.github.dgavrikov.core.kafka.properties;

import lombok.Data;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration properties model for Apache Kafka connectivity, SSL/TLS security,
 * producer settings, and named consumer definitions.
 */
@Data
public class KafkaProperties {
    /** Comma-separated list of host:port pairs for establishing the initial connection to the Kafka cluster. */
    private String bootstrapServers;

    /** SSL/TLS security settings applied to both producers and consumers. */
    private Ssl ssl = new Ssl();

    /** Named consumer configurations keyed by logical consumer section identifier. */
    protected Map<String, Consumer> consumers = new HashMap<>();

    /** Producer configuration properties and logical topic mappings. */
    private Producer producer = new Producer();

    /**
     * Configuration properties for an individual Kafka consumer group and listener container.
     */
    @Data
    public static class Consumer {
        /** Flag indicating whether this consumer listener is enabled. */
        private Boolean enabled;

        /** Whether the consumer's offset is periodically committed in the background. */
        private Boolean enableAutoCommit;

        /** Comma- or semicolon-separated list of topic names to subscribe to. */
        private String topics;

        /** Unique identifier of the consumer group this consumer belongs to. */
        private String groupId;

        /** Behavior when there is no initial offset in Kafka or if the current offset no longer exists (e.g., {@code earliest}, {@code latest}). */
        private String autoOffsetReset;

        /** Number of concurrent listener threads/containers to spawn. */
        private Integer listenerConcurrency;

        /** Maximum delay in milliseconds between invocations of {@code poll()} before the consumer is considered failed. */
        private Integer maxPollIntervalMs;

        /** Maximum number of records returned in a single call to {@code poll()}. */
        private Integer maxPollRecords;

        /** Timeout in milliseconds used to detect consumer failures via Kafka's group management facility. */
        private Integer sessionTimeoutMs = 45000;

        /** Expected time in milliseconds between heartbeats to the consumer coordinator. */
        private Integer heartbeatIntervalMs = 10000;

        /** Maximum number of retry attempts before giving up on a failed record. */
        private long retryAttempts = 10;

        /** Fixed delay in milliseconds between retry attempts. */
        private long retryBackoffMs = 2000;

        /** Enables Java 21 Virtual Threads for executing listener tasks instead of a platform thread pool. */
        private Boolean enableVirtualThread = false;

        /** Additional native Apache Kafka consumer configuration overrides. */
        private Map<String, String> properties = new HashMap<>();
    }

    /**
     * SSL/TLS keystore and truststore configuration for encrypted Kafka connections.
     */
    @Data
    public static class Ssl {
        /** Enables SSL transport security when set to {@code true}. */
        private Boolean enabled;

        /** Keystore containing the client certificate and private key for mutual TLS (mTLS). */
        private Store keyStore = new Store();

        /** Truststore containing trusted CA certificates for verifying Kafka brokers. */
        private Store trustStore = new Store();

        /** Private key password configuration. */
        private Key key = new Key();

        /**
         * Private key credentials inside the keystore.
         */
        @Data
        public static class Key {
            /** Password protecting the private key in the keystore. */
            private String password;
        }

        /**
         * Keystore or truststore file location, type, and password descriptor.
         */
        @Data
        public static class Store {
            /** Store format type (e.g., {@code JKS}, {@code PKCS12}). */
            private String type;

            /** Password used to access the store file. */
            private String password;

            /** Filesystem path to the store file. */
            private String location;
        }
    }

    /**
     * Configuration properties for Kafka message producers.
     */
    @Data
    public static class Producer {
        /** Map of logical topic aliases to physical Kafka topic names. */
        private Map<String, String> topics = new HashMap<>();

        /** Number of acknowledgments the producer requires the leader to have received (e.g., {@code all}, {@code 1}, {@code 0}). */
        private String acks;

        /** Number of retries for transient send failures. */
        private Integer retries;

        /** Additional native Apache Kafka producer configuration overrides. */
        private Map<String, String> properties = new HashMap<>();
    }
}
