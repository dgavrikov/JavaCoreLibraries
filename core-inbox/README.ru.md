# Библиотека транзакционного лога входящих сообщений (Core Transactional Inbox)

Высокопроизводительная реализация паттерна **Transactional Inbox** для высоконагруженных систем на базе **Java 21 Virtual Threads**, обеспечивающая обработку **At-Least-Once** без тяжелого enterprise-оверхеда.

---

## Архитектурные принципы (Staff Design)

1. **Bulkhead Pool Isolation:** Изолированные in-memory очереди, независимые циклы воркеров и раздельные контуры recovery-вычитки по именованным пулам (защита критичного трафика от «шумных соседей» с фолбэком в `DEFAULT`).
2. **Explicit Thread Separation:** Раздельные пулы потоков для low-latency обработки in-memory буфера и фоновых задач СУБД.
3. **Backpressure Guard:** Защита СУБД от перегрузки при заполнении очереди более чем на 50%.
4. **Split-Batching Update & Zero DB Read:** Отказ от чтений на счастливом пути и пакетное обновление статусов через `WHERE message_id IN (:ids)`.

---

## Добавить зависимость в pom.xml

Библиотека поставляется как автономный автоконфигурируемый стартер и требует только базовый драйвер СУБД и `spring-jdbc` в конечном приложении.

```xml
<dependency>
    <groupId>io.github.dgavrikov</groupId>
    <artifactId>core-inbox</artifactId>
</dependency>
```

---

## Конфигурация YAML (application.yml)

Все параметры полностью переопределяемы через переменные окружения контейнера (12-Factor App). Настройки по умолчанию зашиты в Java Records на уровне компиляции.

Обработка сообщений изолирована по пулам (паттерн **Bulkhead**): обязательный пул `DEFAULT` поднимается всегда автоматически, а дополнительные пулы (например, для разделения критичного транзакционного трафика и тяжелых фоновых потоков) задаются в секции `pools`.

```yaml
io:
  github:
    dgavrikov:
      core:
        inbox:
          # Настройки пула по умолчанию (используется, если в плагине не задан getPoolName() или указан неизвестный пул)
          default-pool:
            queue-capacity: \${INBOX_DEFAULT_POOL_QUEUE_CAPACITY:10000}
            initial-delay-ms: \${INBOX_DEFAULT_POOL_INITIAL_DELAY_MS:500}
            scan-interval-delay-ms: \${INBOX_DEFAULT_POOL_SCAN_INTERVAL_MS:25}
            batch-size: \${INBOX_DEFAULT_POOL_BATCH_SIZE:50}

          # Опциональные изолированные пулы обработки (каждый пул имеет свою очередь в памяти и свой цикл воркера)
          pools:
            PAYMENTS:
              queue-capacity: \${INBOX_PAYMENTS_POOL_QUEUE_CAPACITY:5000}
              initial-delay-ms: \${INBOX_PAYMENTS_POOL_INITIAL_DELAY_MS:500}
              scan-interval-delay-ms: \${INBOX_PAYMENTS_POOL_SCAN_INTERVAL_MS:10}
              batch-size: \${INBOX_PAYMENTS_POOL_BATCH_SIZE:100}
            BULK_IMPORT:
              queue-capacity: \${INBOX_BULK_POOL_QUEUE_CAPACITY:2000}
              initial-delay-ms: \${INBOX_BULK_POOL_INITIAL_DELAY_MS:1000}
              scan-interval-delay-ms: \${INBOX_BULK_POOL_SCAN_INTERVAL_MS:100}
              batch-size: \${INBOX_BULK_POOL_BATCH_SIZE:10}

          # Распределенный движок восстановления (поднятие «зависших» PROCESSING и FAILED хвостов в разрезе каждого пула)
          recovery-props:
            initial-delay-ms: \${INBOX_RECOVERY_INITIAL_DELAY_MS:5000}
            recovery-interval-delay-ms: \${INBOX_RECOVERY_INTERVAL_DELAY_MS:60000}
            batch-size: \${INBOX_RECOVERY_BATCH_SIZE:100}
            time-depth-sec: \${INBOX_RECOVERY_TIME_DEPTH_SEC:30}

          # Очистка архивных / успешно обработанных входящих сообщений
          cleanup-props:
            cron-expression: "\${INBOX_CLEANUP_CRON_EXPRESSION:0 0 0 * * *}"
            depth-in-hour: \${INBOX_CLEANUP_DEPTH_IN_HOUR:72}
            batch-size: \${INBOX_CLEANUP_BATCH_SIZE:10000}
```

---

## Схема СУБД (Liquibase Миграция)

Рекомендуется подключить этот файл в ваш основной `db.changelog-master.yaml` через механизм `include`. Индексы используют оптимизацию **частичных индексов PostgreSQL (Partial Indexes)** под стратегию `UNION ALL` рекавери-движка, что полностью исключает `Sequential Scan` и деградацию производительности таблицы `inbox_events` при миллионных объемах. Первичным ключом выступает нативный `message_id`, что гарантирует дедупликацию на уровне ограничений СУБД.

---

## Пример реализации точки интеграции (InboxPayloadPlugin)

Реализуйте этот интерфейс в прикладном или доменном слое вашего сервиса для валидации входящего payload и выполнения чистой бизнес-логики без магии Spring AOP, рефлексии и прокси-оберток. Метод `process` гарантированно исполняется внутри изолированного рантайма на **Java 21 Virtual Threads** и принимает полностью готовый, типизированный контекст.

Через метод `getPoolName()` можно привязать обработчик к выделенному пулу из конфигурации (паттерн **Bulkhead**), чтобы изолировать критичный транзакционный трафик от тяжелых фоновых потоков. Если метод не переопределен или указанный пул отсутствует в конфиге, события автоматически маршрутизируются в пул `DEFAULT`.

```java
package io.github.dgavrikov.examples.inbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dgavrikov.core.inbox.model.InboxEvent;
import io.github.dgavrikov.core.inbox.model.InboxEventType;
import io.github.dgavrikov.core.inbox.model.InboxPayloadPlugin;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
@RequiredArgsConstructor
public class AccountCreatedInboxPlugin implements InboxPayloadPlugin<AccountDto> {

    private final AccountService accountService;
    private final ObjectMapper objectMapper;

    @Override
    public InboxEventType getSupportedType() {
        return () -> "ACCOUNT_CREATED";
    }

    @Override
    public String getPoolName() {
        // Маршрутизируем события в изолированный пул из конфигурации (по умолчанию используется "DEFAULT")
        return "PAYMENTS";
    }

    @Override
    public Optional<AccountDto> validate(String rawPayload) {
        try {
            // Совмещаем десериализацию и базовую структурную проверку на самом входе
            AccountDto dto = objectMapper.readValue(rawPayload, AccountDto.class);

            if (dto.getNumber() == null || dto.getNumber().isBlank()) {
                return Optional.empty(); // Защита от бизнес-мусора
            }

            return Optional.of(dto);
        } catch (Exception e) {
            // Любой синтаксический сбой (Poison Pill) отсекается до похода в базу данных
            return Optional.empty();
        }
    }

    @Override
    public void process(InboxEvent<AccountDto> event) throws Exception {
        // Точка выполнения чистой бизнес-логики в изолированном виртуальном потоке.
        // Доменный контекст уже распакован и доступен внутри иммутабельного рекорда.
        accountService.handleAccountCreation(event.domainContext());
    }

    @Override
    public int getTpsLimit() {
        return 500; // Выделенный лимит пропускной способности (500 TPS) для защиты данной доменной группы
    }

    @Override
    public String getRateLimitGroupId() {
        return "account-processing-group"; // Позволяет объединять разные типы событий под один lock-free лимитер
    }
}
```

---

## Использование в транспортном слое (Kafka Consumer)

Первичная фиксация входящего сообщения и его мгновенная дедупликация на native-ограничениях первичного ключа происходят через `InboxPlatformCoordinator` внутри границ активной транзакции (транспорта или ручной бизнес-сессии). Сообщение попадет в low-latency in-memory очередь **соответствующего пула** для асинхронной обработки виртуальными потоками **строго после успешного коммита транзакции в БД**, полностью исключая race conditions и утерю сообщений при падении пода.

```java
package io.github.dgavrikov.examples.listener;

import io.github.dgavrikov.core.inbox.service.InboxPlatformCoordinator;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;

@Component
@RequiredArgsConstructor
public class AccountKafkaConsumer {

    private final InboxPlatformCoordinator inboxCoordinator;

    @KafkaListener(topics = "account-events-topic", groupId = "core-inbox-account-group")
    @Transactional // Гарантирует атомарную фиксацию в СУБД внутри общей транзакции
    public void onMessage(ConsumerRecord<String, String> record) {
        
        // Передаем сырые данные единственному фасаду платформы. 
        // Вся магия десериализации, валидации, маршрутизации по пулам и дедупликации скрыта внутри.
        boolean accepted = inboxCoordinator.coordinate(
                record.key(), 
                "ACCOUNT_CREATED", 
                record.value(), 
                Map.of("partition", String.valueOf(record.partition())),
                null // traceInfo: если null, координатор автоматически подхватит текущий активный спан трейсинга
        );
        
        if (!accepted) {
            // Метод вернет false как при дубликате, так и при Poison Pill.
            // Мы просто мягко выходим из метода, позволяя Кафке закоммитить оффсет.
            return;
        }
    }
}
```

```

