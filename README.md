# General-Purpose Shared Libraries Project

A monorepo containing a set of reusable corporate starter libraries and core utilities optimized for enterprise applications.

## Modules Overview
1. [core-common-services](#1-core-common-services) – Logging, monitoring, distributed tracing, data masking, and core utility classes.
2. [core-correlation](#2-core-correlation) – Request HTTP header management and context correlation.
3. [core-database-postgresql](#3-core-database-postgresql) – PostgreSQL database interaction and configurations.
4. [core-kafka](#4-core-kafka) – Apache Kafka integration and messaging utilities.
5. [core-logbook-logging](#5-core-logbook-logging) – Inbound and outbound HTTP request/response logging.
6. [core-redis](#6-core-redis) – Redis and Redis Sentinel interaction module.
7. [core-uap-security-web](#7-core-uap-security-web) – Authentication and security service integration.
8. [core-xml](#8-core-xml) – XML processing and data serialization utilities.
9. [core-state-machine](#9-core-state-machine) – Lightweight declarative finite state machine library optimized for High Load conditions.
10. [core-outbox](#10-core-outbox) – Transactional Outbox event log library optimized for Java 21 Virtual Threads execution.
11. [core-inbox](#11-core-inbox) – High-performance Transactional Inbox library with native PostgreSQL partitioning and standalone Virtual Threads execution loops.

## Build and Installation

1. Increment the revision version (`<revision>3.5.0</revision>`) in the root `pom.xml` after making changes.
2. Build and install the project locally:
   ```bash
   mvn clean install
   ```
3. Include the project as a **parent** dependency in your application's `pom.xml`:
   ```xml
   <parent>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-parent</artifactId>
       <version>3.5.0</version>
   </parent> 
   ```

---

## 1. core-common-services

Provides foundational functionality for logging, metrics monitoring, distributed tracing, and data masking, along with common utility classes.

### Key Features
* Optimized collection manipulation utilities.
* Serialization and deserialization utilities with built-in compression.
* Performance-optimized string manipulation utilities.
* Virtual-thread-ready task scheduler configurator.
* **Lock-Free Rate Limiting:** High-throughput throttling mapped per recipient group. Implemented via atomic clocks
  (AtomicLong) and native-compliant thread parking (LockSupport.parkNanos). Scales efficiently across millions of virtual
  threads without blocking core carrier operating system threads.
### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-common-services</artifactId>
   </dependency>
   ```

2. Enable component scanning in your configuration class:
   ```java
   @Configuration
   @ComponentScan(
     basePackages = {
             "io.github.dgavrikov.core.service", // Logging, Monitoring, and Tracing services
             "io.github.dgavrikov.core.config"   // Core JSON and mapping configurations
     })
   public class ImportConfig {
   }
   ```

3. Create a `logback-spring.xml` file inside your `src/main/resources` directory:
   ```xml
   <?xml version="1.0" encoding="UTF-8" ?>
   <configuration>
       <include resource="org/springframework/boot/logging/logback/defaults.xml"/>
       
       <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
           <encoder>
               <pattern>
                   %clr(%d{yyyy-MM-dd HH:mm:ss.SSS}){faint} %clr(%5p) %clr([%t]){faint} %clr([%X{traceId:-},%X{spanId:-}]) %clr(%-40.40logger{39}){cyan}%clr(:){faint} %m%n%wEx
               </pattern>
           </encoder>
       </appender>
       
       <root level="INFO">
           <appender-ref ref="CONSOLE"/>
       </root>
   </configuration>
   ```

### Virtual-Thread-Ready Task Scheduler Configurator

Below is an example of how to implement and use the configurator.

**Configuration**

```java
package com.github.dgavrikov.examples.config;

import config.io.github.dgavrikov.core.SchedulerConfigurationBuilder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.TaskScheduler;

@Configuration
@Slf4j
@RequiredArgsConstructor
public class SchedulerConfig {
    private final Environment env;

    @Bean
    public TaskScheduler metricScheduler() {
        boolean isVirtual = env.getProperty("spring.threads.virtual.enabled", Boolean.class, false);

        return new SchedulerConfigurationBuilder("metric-scheduler-")
                .virtual(isVirtual)
                .poolSize(3)
                .build();
    }

    @Bean
    public TaskScheduler backgroundWorker() {
        boolean isVirtual = env.getProperty("spring.threads.virtual.enabled", Boolean.class, false);

        return new SchedulerConfigurationBuilder("background-worker-")
                .virtual(isVirtual)
                .poolSize(50) // Easily scale the pool size for heavy workloads
                .build();
    }
}
```

**Scheduler Implementation**
```java
package com.github.dgavrikov.examples.scheduler;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class MetricScheduler implements ApplicationListener<ApplicationReadyEvent> {

   @Qualifier("metricScheduler")
   private final TaskScheduler metricScheduler;

   // @Value("${...}")
   private String cron = "*/15 * * * * *";

   @Override
   public void onApplicationEvent(@NonNull ApplicationReadyEvent event) {
      var cronTrigger = new CronTrigger(cron);
      metricScheduler.schedule(this::process, cronTrigger);
   }

   public void process() {
      // Task execution logic goes here
   }
}
```

** Jackson Implementation**

```java
package com.github.dgavrikov.examples.config;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.dgavrikov.core.encoding.OffsetDateTimeDeserializer;
import io.github.dgavrikov.core.encoding.OffsetDateTimeSerializer;
import org.springframework.context.annotation.Configuration;

import java.time.OffsetDateTime;

@Configuration
public class JsonConfig {
   public ObjectMapper objectMapper() {
      var builder = JsonMapper.builder()
              .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
              .configure(MapperFeature.DEFAULT_VIEW_INCLUSION, true)
              .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
              .defaultPropertyInclusion(
                      JsonInclude.Value.construct(JsonInclude.Include.NON_NULL, JsonInclude.Include.USE_DEFAULTS)
              );

      //Add time module
      var timeModule = new JavaTimeModule()
              .addSerializer(OffsetDateTime.class, new OffsetDateTimeSerializer())
              .addDeserializer(OffsetDateTime.class, new OffsetDateTimeDeserializer());
      builder.addModule(timeModule);

      // Add sanitize
      var sanitize = new SimpleModule()
              .addSerializer(String.class, new NullCharSanitizingStringSerializer())
              .addKeySerializer(String.class, new NullCharSanitizingStringSerializer.KeySerializer())
              .addDeserializer(String.class, new NullCharSanitizingStringDeserializer());
      builder.addModule(sanitize);

      return builder
              .visibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY)
              .build();
   }
}

```

---

## 2. core-correlation

Manages incoming and outgoing HTTP request headers to maintain execution context across microservices.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-correlation</artifactId>
   </dependency>
   ```

### Custom Correlation Mapping

n example of how a custom mapping is configured within a microservice:

```java
@Component
public class UserCorrelationMapping implements CustomCorrelationMapping {
    @Override
    public Map<String, String> getMapping() {
        return Map.of("USER_ID", "user_uid");
    }
}

```

Mapping from the Credit team (higher priority order = 10, will override the base values):

```java
@Component
public class CreditCorrelationMapping implements CustomCorrelationMapping {
    @Override
    public Map<String, String> getMapping() {
        return Map.of(
            "CREDIT_ACCOUNT_UID", "credit_acc_no",
            CorrelationMdcKeys.CORRELATION_ID, "X-Correlation-Cred" // Overrides the default X-Correlation-Id
        );
    }

    @Override
    public int getOrder() {
        return 10; // Guarantees this mapping is applied AFTER the base and user mappings
    }
}

```

---

## 3. core-database-postgresql

Provides seamless interaction with PostgreSQL relational databases.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-database-postgresql</artifactId>
   </dependency>
   ```

2. Import `PostgresConfig` into your configuration class:
   ```java
   import io.github.dgavrikov.core.config.database.PostgresConfig;
   import org.springframework.context.annotation.Configuration;
   import org.springframework.context.annotation.Import;

   @Configuration
   @Import(PostgresConfig.class)
   public class ImportConfig {
   }
   ```

3. Configure the required properties in your `application.yml`:
   * `repository-packages` – Specifies the base packages for scanning `@Entity` classes and `JpaRepository` interfaces.
   * `change-log` – Specifies the location of Liquibase database migration files.

   ```yaml
   spring:
     datasource:
       properties:
         repository-packages: com.github.dgavrikov
     liquibase:
       change-log: classpath:/db/changelog/db.master.yml
   ```

For detailed configuration parameters, refer to the [Postgres Module Documentation](./core-database-postgresql/README.md).

---

## 4. core-kafka

Provides out-of-the-box integration with Apache Kafka for event-driven messaging.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-kafka</artifactId>
   </dependency>
   ```
2. Configure application properties: [YAML Configuration Guide](./core-kafka/README.md)
3. Set up custom configuration classes: [Java Config Guide](./core-kafka/README.md)
4. Implement a message producer: [Producer Example](./core-kafka/README.md)
5. Implement a message subscriber: [Subscriber Example](./core-kafka/README.md)

---

## 5. core-logbook-logging

Automates high-performance logging for inbound and outbound HTTP requests and responses using Zalando Logbook integration.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-logbook-logging</artifactId>
   </dependency>
   ```

---

## 6. core-redis

Provides integration with Redis and Redis Sentinel clusters for high-performance caching and state management.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-redis</artifactId>
   </dependency>
   ```

2. Enable the Redis configuration using component scanning:
   ```java
   @Configuration
   @ComponentScan(basePackageClasses = {AutoConfigurationRedis.class})
   public class ImportConfig {
   }
   ```

---

## 7. core-uap-security-web

Provides seamless integration with the centralized authentication and Identity Provider (IdP) service.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-uap-security-web</artifactId>
   </dependency>
   ```
2. Configure application properties: [YAML Configuration Guide](./core-uap-security-web/README.md)
3. Set up custom configuration classes: [Java Config Guide](./core-uap-security-web/README.md)

---

## 8. core-xml

Provides utilities for advanced XML processing, parsing, and data serialization.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-xml</artifactId>
   </dependency>
   ```

2. Enable the XML configuration in your configuration class:
   ```java
   import xml.io.github.dgavrikov.core.AutoConfigurationXml;
   import org.springframework.context.annotation.ComponentScan;
   import org.springframework.context.annotation.Configuration;

   @Configuration
   @ComponentScan(basePackages = {
           "io.github.dgavrikov.core.xml.config",
           "io.github.dgavrikov.core.xml.service"
   }, basePackageClasses = {AutoConfigurationXml.class})
   public class ImportConfig {
   }
   ```

3. Configure the base package properties in your `application.yml`:
   ```yaml
   com:
     github:
       dgavrikov:
         core:
           xml:
             properties: io.github.dgavrikov
   ```

## 9. core-state-machine

Provides a robust, high-performance, and fully stateless finite state machine architecture leveraging Java Records with native run-to-completion (RTC) cycle execution and zero runtime allocation overhead under extreme High Load.

### Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-state-machine</artifactId>
   </dependency>
   ```
2. Configure application properties: [YAML Configuration Guide](./core-state-machine/README.md#yaml-configuration-reference)
3. Set up custom configuration classes: [Java Config Guide](./core-state-machine/README.md#java-configuration)
4. Implement a domain model and handlers: [Implementation Examples](./core-state-machine/README.md#domain-model-implementation-example)

## 10. core-outbox

Provides a robust, isolated, and high-performance implementation of the **Transactional Outbox** pattern, specifically 
designed for high-throughput processing and brokerage systems. It guarantees **At-Least-Once** event delivery with zero 
enterprise overhead, completely eliminating heavy AOP aspects and Spring proxy-magic.

### Key Features
1. **Explicit Thread Separation:** Distinct execution pools (TaskScheduler) are registered for the low-latency critical 
path (event publishing) and heavy background database tasks (recovery/purge). Database maintenance routines will never 
block broker event ingestion.
2. **Backpressure Guard:** Automated database protection. If the in-memory queue utilization exceeds 50%, the background 
polling worker (Recovery) yields execution cycles, eliminating parasitic database overhead during high load.
3. **Lock-Free Rate Limiting:** High-throughput throttling mapped per recipient group. Implemented via atomic clocks 
(AtomicLong) and native-compliant thread parking (LockSupport.parkNanos). Scales efficiently across millions of virtual 
threads without blocking core carrier operating system threads.
4. **Split-Batching Update:** Network round-trip minimization. Successful execution statuses are updated via a single 
batch `WHERE id IN (:ids)` query, reducing network and disk I/O strain up to 50x.
5. **Zero-Allocation Data Mapping:** Custom stream-based database row mapping via clean functional lambdas, preventing 
intermediate garbage collection overhead on high-load critical processing paths.

## Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-state-machine</artifactId>
   </dependency>
   ```
2. The library operates as a self-contained, auto-configuring starter. The configuration layer **OutboxAutoConfiguration** 
is booted automatically using the modern `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` 
standard. No additional manual @Import or @ComponentScan directives are required within your application.
   ```yaml
   databaseChangeLog:
    - include:
      file: classpath:/db/changelog/core-outbox/db.changelog-outbox-1.0.yml
   ```
3. Include the schema migration script for the outbox_events table into your primary Liquibase changelog-master file:
   ```yaml
   databaseChangeLog:
    - include:
      file: classpath:/db/changelog/core-outbox/db.changelog-outbox-1.0.yml
   ```
4. Fine-tune processing boundaries and constraints within your application.yml if necessary:
```yaml
io:
  github:
    dgavrikov:
      core:
        outbox:
          in-memory-queue:
            capacity: ${OUTBOX_IN_MEMORY_QUEUE_CAPACITY:10000}
          batch-publisher:
            scan-memory-queue-interval-delay-ms: ${OUTBOX_BATCH_PUBLISHER_SCAN_INTERVAL_MS:25}
            batch-size: ${OUTBOX_BATCH_PUBLISHER_BATCH_SIZE:50}
```

## 11. core-inbox

Provides a robust, isolated, and high-performance implementation of the **Transactional Inbox** pattern, specifically engineered for high-throughput processing, transactional, and brokerage systems. It guarantees **At-Least-Once** inbound message ingestion, native database-level deduplication, and isolated execution with zero enterprise overhead, completely eliminating heavy AOP aspects and Spring proxy-magic.

### Key Features

1. **Time-Series PostgreSQL Partitioning:** Eliminates B-Tree index bloat and vacuum degradation under relentless write load. Inbound events are routed into native daily tables (`PARTITION BY RANGE (created_at)`), making historical log purging entirely free for CPU and disk I/O via instant `DROP TABLE` routines.
2. **Zero-DB-Read & Single-Facade Ingestion:** Inbound wire data is parsed, validated against business schemas, and written directly in a `PROCESSING` state. The single platform facade `InboxPlatformCoordinator` handles deduplication natively via compound primary keys `(message_id, created_at)` without any intermediate database lookups on the happy path.
3. **Poison Pill Isolation Boundary:** Intercepts corrupt or malformed message strings at the edge via the strict `validate()` plugin contract. Invalid events are isolated before hitting the database, preventing recovery threads from spinning infinitely and degrading system performance.
4. **Lock-Free Rate Limiting:** High-throughput inbound throttling mapped per processing group. Implemented via atomic clocks (`AtomicLong`) and native-compliant thread parking (`LockSupport.parkNanos`). Scales efficiently across millions of virtual threads handling domain business logic without blocking core carrier operating system threads.
5. **Explicit Thread Separation:** Distinct execution pools (`TaskScheduler`) decouple low-latency in-memory buffer draining from heavy background DDL maintenance loops (daily partition preallocation and table drops).
6. **Split-Batching Status Update:** Minimizes network round-trips to PostgreSQL. Successful virtual thread executions and backoff retry transitions are collated and flushed in single aggregate `WHERE message_id IN (:ids)` batch queries.

## Quick Start

1. Add the dependency to your `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-inbox</artifactId>
   </dependency>
   ```
2. The library operates as a self-contained, auto-configuring starter. The configuration layer `InboxAutoConfiguration` is booted automatically using the modern `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` standard. No manual `@Import` or `@ComponentScan` directives are required.
3. Include the parent schema migration script for the base `inbox_events` table into your primary Liquibase changelog-master file (note that concrete child partition tables are dynamically managed via the Java runtime):
   ```yaml
   databaseChangeLog:
     - include:
         file: classpath:/db/changelog/core-inbox/db.changelog-inbox-1.0.yml
   ```
4. Fine-tune processing boundaries, partition preallocation depth, and virtual thread constraints within your `application.yml` if necessary:
   ```yaml
   io:
     github:
       dgavrikov:
         core:
           inbox:
             in-memory-queue:
               capacity: \${INBOX_IN_MEMORY_QUEUE_CAPACITY:10000}
             worker-props:
               scan-memory-queue-interval-delay-ms: \${INBOX_WORKER_SCAN_INTERVAL_MS:25}
               batch-size: \${INBOX_WORKER_BATCH_SIZE:50}
             recovery-props:
               recovery-interval-delay-ms: \${INBOX_RECOVERY_INTERVAL_DELAY_MS:60000}
               batch-size: \${INBOX_RECOVERY_BATCH_SIZE:100}
               time-depth-sec: \${INBOX_RECOVERY_TIME_DEPTH_SEC:30}
             cleanup-props:
               cron-expression: "\${INBOX_CLEANUP_CRON_EXPRESSION:0 0 0 * * *}"
               depth-in-hour: \${INBOX_CLEANUP_DEPTH_IN_HOUR:72} # Evaluated dynamically into drop days
   ```
