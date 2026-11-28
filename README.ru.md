# Проект библиотек общего назначения

Репозиторий включает в себя набор переиспользуемых стартеров и базовых утилит, оптимизированных для enterprise-приложений.

## Список библиотек
1. [core-common-services](#1-core-common-services) – библиотека для работы с логированием, мониторингом, трассировкой и маскированием данных. Базовые утилиты.
2. [core-correlation](#2-core-correlation) – библиотека для работы с хедерами запросов и контекстом выполнения.
3. [core-database-postgresql](#3-core-database-postgresql) – библиотека для взаимодействия с СУБД PostgreSQL.
4. [core-kafka](#4-core-kafka) – библиотека для интеграции и взаимодействия с Apache Kafka.
5. [core-logbook-logging](#5-core-logbook-logging) – библиотека логирования входящих и исходящих HTTP-запросов и ответов.
6. [core-redis](#6-core-redis) – библиотека для взаимодействия с Redis и Redis Sentinel.
7. [core-uap-security-web](#7-core-uap-security-web) – библиотека для интеграции с сервисом аутентификации и безопасности.
8. [core-xml](#8-core-xml) – библиотека для обработки XML и сериализации данных.
9. [core-state-machine](#9-core-state-machine) – библиотека легковесной декларативной машины состояний, оптимизированная под High Load.
10. [core-outbox](#10-core-outbox) – библиотека транзакционного лога событий (Transactional Outbox), оптимизированная под виртуальные потоки.
11. [core-inbox](#11-core-inbox) – библиотека транзакционного лога входящих сообщений (Transactional Inbox) с нативным секционированием PostgreSQL и рантаймом на виртуальных потоках.

## Сборка и установка

1. После внесения изменений обновите версию ревизии (`<revision>3.5.0</revision>`) в корневом `pom.xml`.
2. Выполните сборку и локальную установку проекта:
   ```bash
   mvn clean install
   ```
3. Подключите проект в ваше приложение в качестве **parent** зависимости:
   ```xml
   <parent>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-parent</artifactId>
       <version>3.5.0</version>
   </parent> 
   ```

---

## 1. core-common-services

Предоставляет базовую функциональность для работы с логированием, мониторингом метрик, распределенной трассировкой и маскированием данных, а также общие утилитарные классы.

### Основные возможности
* Оптимизированные утилиты для работы с коллекциями.
* Утилиты сериализации и десериализации со встроенной поддержкой сжатия данных.
* Высокопроизводительные утилиты для работы со строками.
* Конфигуратор планировщика с поддержкой виртуальных потоков.
* **Rate Limiting:** Ограничение TPS по группам получателей выполнено на базе атомиков (`AtomicLong`) и `native-compliant`
  парковки потоков (`LockSupport.parkNanos`). Идеально масштабируется на миллионы виртуальных потоков без блокировки
  потоков-носителей (`Carrier Threads`) ОС.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-common-services</artifactId>
   </dependency>
   ```

2. Включите сканирование компонентов в вашем конфигурационном классе:
   ```java
   @Configuration
   @ComponentScan(
     basePackages = {
             "io.github.dgavrikov.core.service", // Сервисы логирования, мониторинга и трассировки
             "io.github.dgavrikov.core.config"   // Базовые конфигурации JSON и маппинга
     })
   public class ImportConfig {
   }
   ```

3. Создайте файл `logback-spring.xml` в директории `src/main/resources`:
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

### Конфигуратор планировщика с поддержкой виртуальных потоков.

Пример использования конфигуратора.

**Конфигурация.**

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
                .poolSize(50) // для тяжелых задач пул можно легко увеличить
                .build();
    }
}
```

**Планировщик.**

```java
package com.github.dgavrikov.examples.scheduler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class MetricScheduler implements ApplicationListener<ApplicationReadyEvent> {

    @Qualifier("metricScheduler")
    private final TaskScheduler metricScheduler;

    ///@Value("${...}")
    private String cron = "*/15 * * * * *";

   @Override
   public void onApplicationEvent(@NonNull ApplicationReadyEvent event) {
      var cronTrigger = new CronTrigger(cron);
      metricScheduler.schedule(this::process, cronTrigger);
   }

    public void process() {
        // do run
    }
}
```

**Конфигурация Jackson**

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

Управляет входящими и исходящими HTTP-заголовками для сохранения сквозного контекста выполнения между микросервисами.
Служит для организации сквозной трассировки (Distributed Tracing), которая связывает логи разных микросервисов в единую 
цепочку, позволяя по одному traceId отследить путь запроса от фронтенда до базы данных.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-correlation</artifactId>
   </dependency>
   ```

### Пользовательский маппинг 
Пример того, как выглядит пользовательский маппинг в сервисе.

```java
@Component
public class UserCorrelationMapping implements CustomCorrelationMapping {
    @Override
    public Map<String, String> getMapping() {
        return Map.of("USER_ID", "user_uid");
    }
}
```

Маппинг от команды Credit (Повышенный приоритет order = 10, перетрет базовые значения):

```java
@Component
public class CreditCorrelationMapping implements CustomCorrelationMapping {
    @Override
    public Map<String, String> getMapping() {
        return Map.of(
            "CREDIT_ACCOUNT_UID", "credit_acc_no",
            CorrelationMdcKeys.CORRELATION_ID, "X-Correlation-Cred" // Перетрет дефолтный X-Correlation-Id
        );
    }

    @Override
    public int getOrder() {
        return 10; // Гарантирует, что этот маппинг наложится ПОДЖЕ базового и юзерского
    }
}
```
---

## 3. core-database-postgresql

Библиотека для взаимодействия с СУБД PostgreSQL.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-database-postgresql</artifactId>
   </dependency>
   ```

2. Импортируйте `PostgresConfig` в ваш конфигурационный класс:
   ```java
   import io.github.dgavrikov.core.config.database.PostgresConfig;
   import org.springframework.context.annotation.Configuration;
   import org.springframework.context.annotation.Import;

   @Configuration
   @Import(PostgresConfig.class)
   public class ImportConfig {
   }
   ```

3. Переопределите параметры в `application.yml`:
   * `repository-packages` — расположение сканируемых файлов `@Entity` и интерфейсов `JpaRepository`.
   * `change-log` — расположение файлов миграции базы данных Liquibase.

   ```yaml
   spring:
     datasource:
       properties:
         repository-packages: io.github.dgavrikov
     liquibase:
       change-log: classpath:/db/changelog/db.master.yml
   ```

Дополнительные сведения о параметрах настройки можно получить [тут](./core-database-postgresql/README.ru.md).

---

## 4. core-kafka

Библиотека для взаимодействия с брокером сообщений Apache Kafka.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-kafka</artifactId>
   </dependency>
   ```
2. Настройте конфигурацию параметров: [Ссылка на руководство по YAML](./core-kafka/README.ru.md)
3. Создайте классы конфигурации: [Ссылка на руководство по Java Config](./core-kafka/README.ru.md)
4. Пример реализации продюсера: [Ссылка на Producer Example](./core-kafka/README.ru.md)
5. Пример реализации подписчика: [Ссылка на Subscriber Example](./core-kafka/README.ru.md)

---

## 5. core-logbook-logging

Библиотека для автоматического логирования входящих и исходящих HTTP-запросов и ответов.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-logbook-logging</artifactId>
   </dependency>
   ```

---

## 6. core-redis

Библиотека для взаимодействия с Redis и Redis Sentinel для обеспечения работы кэширования и распределенных данных.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-redis</artifactId>
   </dependency>
   ```

2. Подключите конфигурацию Redis через сканирование компонентов:
   ```java
   @Configuration
   @ComponentScan(basePackageClasses = {AutoConfigurationRedis.class})
   public class ImportConfig {
   }
   ```

---

## 7. core-uap-security-web

Библиотека для интеграции с сервисом аутентификации и проверки прав доступа.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-uap-security-web</artifactId>
   </dependency>
   ```
2. Настройте конфигурацию параметров: [Ссылка на руководство по YAML](./core-uap-security-web/README.ru.md)
3. Создайте классы конфигурации: [Ссылка на руководство по Java Config](./core-uap-security-web/README.ru.md)

---

## 8. core-xml

Библиотека для обработки XML-документов и сериализации данных.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-xml</artifactId>
   </dependency>
   ```

2. Настройте автоконфигурацию в вашем конфигурационном классе:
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

3. Переопределите параметры базового пакета в `application.yml`:
   ```yaml
   io:
     github:
       dgavrikov:
         core:
           xml:
             properties: io.github.dgavrikov
   ```

## 9. core-state-machine

Предоставляет надежную, высокопроизводительную и полностью Stateless-архитектуру конечного автомата на базе Java Records со встроенным сквозным Run-To-Completion (RTC) выполнением без оверхеда и аллокаций памяти в High Load.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-state-machine</artifactId>
   </dependency>
   ```
2. Настройте конфигурацию параметров: [Ссылка на руководство по YAML](./core-state-machine/README.ru.md#конфигурация-yaml)
3. Создайте классы конфигурации: [Ссылка на руководство по Java Config](./core-state-machine/README.ru.md#конфигурация-классов-java)
4. Пример реализации доменной модели и хэндлеров: [Ссылка на примеры](./core-state-machine/README.ru.md#пример-реализации-доменной-модели)

## 10. core-outbox

Предоставляет надежную, изолированную и высокопроизводительную реализацию паттерна **Transactional Outbox**, разработанную 
специально для высоконагруженных процессинговых и брокерских систем. Гарантирует доставку сообщений **At-Least-Once** 
без enterprise-оверхеда, тяжелых AOP-аспектов и Spring-магии.

### Как подключить

1. Добавьте зависимость в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-outbox</artifactId>
   </dependency>
   ```
2. Библиотека поставляется как автономный автоконфигурируемый стартер. Конфигурация **OutboxAutoConfiguration** подгружается 
автоматически через стандарт `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`. Никаких 
дополнительных @Import или @ComponentScan в вашем приложении прописывать **не требуется**.
3. Включите миграцию таблицы `outbox_events` в ваш основной Liquibase `changelog-мастер`:
   ```yaml
   databaseChangeLog:
    - include:
      file: classpath:/db/changelog/core-outbox/db.changelog-outbox-1.0.yml
   ```
4. Переопределите параметры и лимиты в вашем application.yml (при необходимости):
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

Предоставляет надежную, изолированную и высокопроизводительную реализацию паттерна **Transactional Inbox**, разработанную специально для высоконагруженных транзакционных, процессинговых и брокерских систем. Гарантирует надежный прием, дедупликацию и обработку входящих сообщений **At-Least-Once** на native-ограничениях СУБД без enterprise-оверхеда, тяжелых AOP-аспектов и Spring-магии.

### Ключевые особенности
1. **Нативное секционирование PostgreSQL (Time-Series):** Полностью исключает раздувание индексов (Index Bloat) и деградацию производительности СУБД под непрерывной high-load нагрузкой на запись. Входящие события нарезаются в физически изолированные дневные таблицы (`PARTITION BY RANGE (created_at)`), благодаря чему очистка архивных логов выполняется мгновенно и абсолютно бесплатно для CPU и дискового I/O через команду `DROP TABLE`.
2. **Zero-DB-Read и единый фасад приема:** Входящие данные валидируются до похода в базу и пишутся сразу в статусе `PROCESSING`. Единый фасад платформы `InboxPlatformCoordinator` обеспечивает мгновенную дедупликацию на уровне составного первичного ключа `(message_id, created_at)` без промежуточных чтений (выборок `SELECT`) СУБД на счастливом пути.
3. **Изоляция «отравленных» сообщений (Poison Pills):** Жесткий контракт `validate()` на уровне плагинов совмещает десериализацию и проверку бизнес-схемы на самом входе в систему. Любой синтаксический или структурный мусор отсекается до записи в базу данных, защищая потоки рекавери от бесконечного цикла аварийного разбора.
4. **Lock-Free Rate Limiting:** Высокопроизводительный троттлинг входящего трафика, изолированный по доменным группам плагинов. Реализован на базе атомарных часов (`AtomicLong`) и потокобезопасной парковки потоков (`LockSupport.parkNanos`). Эффективно масштабируется на миллионы виртуальных потоков, обрабатывающих бизнес-логику, без блокировки несущих операционных потоков (Carrier Threads) ОС.
5. **Явное разделение пулов потоков (Explicit Thread Separation):** Раздельные пулы исполнителей (`TaskScheduler`) полностью изолируют low-latency критический путь выгребания in-memory буфера воркерами от тяжелых фоновых задач администрирования БД (динамическая нарезка партиций на дни вперед и снос старых таблиц).
6. **Конвейерный Split-Batching апдейт:** Снижение сетевых round-trip до минимума. Статусы успешного выполнения доменной логики на виртуальных потоках и переходы по экспоненциальному бэкаффу для сбойных записей агрегируются и сбрасываются в СУБД одной транзакционной пачкой через эффективный запрос `WHERE message_id IN (:ids)`.

### Как подключить

1. Добавьте dependency в ваш `pom.xml`:
   ```xml
   <dependency>
       <groupId>io.github.dgavrikov</groupId>
       <artifactId>core-inbox</artifactId>
   </dependency>
   ```
2. Библиотека поставляется как автономный автоконфигурируемый стартер. Конфигурация **InboxAutoConfiguration** подгружается автоматически через стандарт `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`. Никаких дополнительных `@Import` или `@ComponentScan` в приложении прописывать **не требуется**.
3. Включите миграцию базовой родительской таблицы `inbox_events` в ваш основной Liquibase `changelog-мастер` (конкретные дочерние дневные партиции динамически создаются и администрируются Java-рантаймом стартера):
   ```yaml
   databaseChangeLog:
     - include:
         file: classpath:/db/changelog/core-inbox/db.changelog-inbox-1.0.yml
   ```
4. Настройте параметры емкости буферов, глубины преаллокации партиций и лимиты воркеров в вашем `application.yml` (при необходимости):
   ```yaml
   io:
     github:
       dgavrikov:
         core:
           inbox:
             # Внутренняя low-latency очередь для быстрой разгрузки транспортных потоков консьюмеров
             in-memory-queue:
               capacity: \${INBOX_IN_MEMORY_QUEUE_CAPACITY:10000}
             # Настройки воркеров для разбора памяти виртуальными потоками
             worker-props:
               scan-memory-queue-interval-delay-ms: \${INBOX_WORKER_SCAN_INTERVAL_MS:25}
               batch-size: \${INBOX_WORKER_BATCH_SIZE:50}
             # Движок рекавери для распределенного Multi-Pod окружения (FOR UPDATE SKIP LOCKED)
             recovery-props:
               recovery-interval-delay-ms: \${INBOX_RECOVERY_INTERVAL_DELAY_MS:60000}
               batch-size: \${INBOX_RECOVERY_BATCH_SIZE:100}
               time-depth-sec: \${INBOX_RECOVERY_TIME_DEPTH_SEC:30}
             # Очистка логов (автоматически рассчитывается под моментальный DROP старых партиций)
             cleanup-props:
               cron-expression: "\${INBOX_CLEANUP_CRON_EXPRESSION:0 0 0 * * *}"
               depth-in-hour: \${INBOX_CLEANUP_DEPTH_IN_HOUR:72}
   ```
