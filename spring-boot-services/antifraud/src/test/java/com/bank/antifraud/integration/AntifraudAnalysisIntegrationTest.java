package com.bank.antifraud.integration;

import com.bank.antifraud.dto.SuspiciousAccountTransferDto;
import com.bank.antifraud.dto.SuspiciousCardTransferDto;
import com.bank.antifraud.dto.SuspiciousPhoneTransferDto;
import com.bank.antifraud.outbox.OutboxEvent;
import com.bank.antifraud.outbox.OutboxRepository;
import com.bank.antifraud.repository.SuspiciousAccountTransferRepository;
import com.bank.antifraud.repository.SuspiciousCardTransferRepository;
import com.bank.antifraud.repository.SuspiciousPhoneTransferRepository;
import com.bank.antifraud.service.SuspiciousTransferService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Интеграционные тесты анализа подозрительных переводов.
 * <p>
 * Что нельзя проверить Mockito-тестами, но критично для финансового сервиса:
 * <p>
 * 1. Уникальный индекс suspicious_*_id_key — реальный PostgreSQL проверит нарушение,
 * Mockito просто вернёт мок без каких-либо индексов.
 * <p>
 * 2. Liquibase-миграции применяются корректно — все три таблицы созданы,
 * outbox_events таблица существует со своей структурой.
 * <p>
 * 3. Spring Data JDBC vs JPA — именно JDBC-репозитории работают с реальной схемой.
 * Если в entity @Table("wrong_table") — тест упадёт, Mockito — нет.
 * <p>
 * 4. OutboxRelayScheduler реально отправляет в Kafka — асинхронная проверка
 * через Awaitility невозможна с мок-объектами.
 * <p>
 * 5. Граничные значения порога (ровно 10 000) — бизнес-логика на реальных данных.
 */
@DisplayName("Antifraud Service — Integration Tests")
class AntifraudAnalysisIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private SuspiciousTransferService transferService;
    @Autowired
    private SuspiciousCardTransferRepository cardRepo;
    @Autowired
    private SuspiciousPhoneTransferRepository phoneRepo;
    @Autowired
    private SuspiciousAccountTransferRepository accountRepo;
    @Autowired
    private OutboxRepository outboxRepository;

    private KafkaConsumer<String, String> kafkaConsumer;

    @BeforeEach
    void setUp() {
        outboxRepository.deleteAll();
        cardRepo.deleteAll();
        phoneRepo.deleteAll();
        accountRepo.deleteAll();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        kafkaConsumer = new KafkaConsumer<>(props);
        kafkaConsumer.subscribe(List.of("suspicious-transfers.result"));
    }

    @AfterEach
    void tearDown() {
        kafkaConsumer.close();
    }

    // ── Тест 1: Большая сумма — карта ────────────────────────────────────────

    @Test
    @DisplayName("Карта > 10 000: analyzeCardTransfer → blocked=true + запись в БД и Outbox")
    void analyzeCardTransfer_largeAmount_markedBlockedAndSuspicious() {
        Integer transferId = 101;

        SuspiciousCardTransferDto result =
                transferService.analyzeCardTransfer(new BigDecimal("15000.00"), transferId);

        assertThat(result.isBlocked()).isTrue();
        assertThat(result.isSuspicious()).isTrue();
        assertThat(result.getCardTransferId()).isEqualTo(transferId);
        assertThat(result.getBlockedReason()).isEqualTo("Very big amount");

        // Реальная запись в PostgreSQL через Spring Data JDBC
        assertThat(cardRepo.count()).isEqualTo(1);
        var saved = cardRepo.findById(result.getId()).orElseThrow();
        assertThat(saved.isBlocked()).isTrue();

        // Outbox-запись создана в той же транзакции
        List<OutboxEvent> events = toList(outboxRepository.findAll());
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getTopic()).isEqualTo("suspicious-transfers.result");
        assertThat(events.get(0).getPartitionKey()).isEqualTo(String.valueOf(transferId));
        assertThat(events.get(0).getEventType()).isEqualTo("CardTransferAnalyzed");
        assertThat(events.get(0).getPayload()).contains("\"blocked\":true");
        assertThat(events.get(0).getSentAt()).isNull();
    }

    // ── Тест 2: Нормальная сумма — карта ─────────────────────────────────────

    @Test
    @DisplayName("Карта <= 10 000: analyzeCardTransfer → blocked=false, запись всё равно сохраняется")
    void analyzeCardTransfer_normalAmount_notBlocked() {
        SuspiciousCardTransferDto result =
                transferService.analyzeCardTransfer(new BigDecimal("5000.00"), 102);

        assertThat(result.isBlocked()).isFalse();
        assertThat(result.isSuspicious()).isFalse();
        assertThat(result.getBlockedReason()).isEqualTo("Norm");
        assertThat(cardRepo.count()).isEqualTo(1);

        // Outbox создаётся для любого результата анализа
        List<OutboxEvent> events = toList(outboxRepository.findAll());
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getPayload()).contains("\"blocked\":false");
    }

    // ── Тест 3: Телефонный перевод ────────────────────────────────────────────

    @Test
    @DisplayName("Телефон > 10 000: analyzePhoneTransfer → blocked=true + Outbox с правильным eventType")
    void analyzePhoneTransfer_largeAmount_blockedAndOutbox() {
        Integer transferId = 201;

        SuspiciousPhoneTransferDto result =
                transferService.analyzePhoneTransfer(new BigDecimal("20000.00"), transferId);

        assertThat(result.isBlocked()).isTrue();
        assertThat(result.getPhoneTransferId()).isEqualTo(transferId);
        assertThat(phoneRepo.count()).isEqualTo(1);

        List<OutboxEvent> events = toList(outboxRepository.findAll());
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getEventType()).isEqualTo("PhoneTransferAnalyzed");
        assertThat(events.get(0).getPartitionKey()).isEqualTo(String.valueOf(transferId));
    }

    // ── Тест 4: Счётный перевод ───────────────────────────────────────────────

    @Test
    @DisplayName("Счёт > 10 000: analyzeAccountTransfer → blocked=true + отдельная таблица")
    void analyzeAccountTransfer_largeAmount_blockedAndSeparateTable() {
        Integer transferId = 301;

        SuspiciousAccountTransferDto result =
                transferService.analyzeAccountTransfer(new BigDecimal("50000.00"), transferId);

        assertThat(result.isBlocked()).isTrue();
        assertThat(result.getAccountTransferId()).isEqualTo(transferId);

        // Пишется в suspicious_account_transfers — не в card и не в phone
        assertThat(accountRepo.count()).isEqualTo(1);
        assertThat(cardRepo.count()).isZero();
        assertThat(phoneRepo.count()).isZero();

        assertThat(toList(outboxRepository.findAll()).get(0).getEventType())
                .isEqualTo("AccountTransferAnalyzed");
    }

    // ── Тест 5: Уникальный индекс на transfer_id ──────────────────────────────

    @Test
    @DisplayName("Уникальный индекс suspicious_card_transfer_id_key: дублирование transfer_id → исключение")
    void analyzeCardTransfer_duplicateTransferId_throwsConstraintViolation() {
        Integer transferId = 999;

        transferService.analyzeCardTransfer(new BigDecimal("5000.00"), transferId);
        assertThat(cardRepo.count()).isEqualTo(1);

        // Повторная попытка с тем же transfer_id нарушает уникальный индекс
        // Это подтверждает: индекс реально создан Liquibase-миграцией в PostgreSQL
        org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                () -> transferService.analyzeCardTransfer(new BigDecimal("8000.00"), transferId));
    }

    // ── Тест 6: OutboxRelayScheduler → Kafka доставка ─────────────────────────

    @Test
    @DisplayName("OutboxRelayScheduler публикует событие в Kafka в течение 5 секунд")
    void outboxRelay_publishesEventToKafka() {
        Integer transferId = 401;
        transferService.analyzeCardTransfer(new BigDecimal("12000.00"), transferId);

        // OutboxRelayScheduler (fixedDelay=500ms) асинхронно отправляет в Kafka
        await().atMost(5, SECONDS).untilAsserted(() -> {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofMillis(500));
            assertThat(records.isEmpty()).isFalse();

            var record = records.iterator().next();
            assertThat(record.key()).isEqualTo(String.valueOf(transferId));
            assertThat(record.value()).contains("CardTransferAnalyzed");
            assertThat(record.value()).contains("\"blocked\":true");
        });

        // После отправки — outbox_events.sent_at проставлен, нет pending событий
        await().atMost(5, SECONDS).untilAsserted(() ->
                assertThat(outboxRepository.findPendingEvents()).isEmpty()
        );
    }

    // ── Тест 7: Чтение сохранённого анализа ──────────────────────────────────

    @Test
    @DisplayName("getCardTransfer возвращает сохранённый результат анализа из PostgreSQL")
    void getCardTransfer_afterAnalysis_returnsPersistedResult() {
        Integer transferId = 501;
        transferService.analyzeCardTransfer(new BigDecimal("3000.00"), transferId);

        var saved = cardRepo.findAll().iterator().next();
        SuspiciousCardTransferDto fetched =
                transferService.getCardTransfer(Math.toIntExact(saved.getId()));

        assertThat(fetched.getCardTransferId()).isEqualTo(transferId);
        assertThat(fetched.isBlocked()).isFalse();
        assertThat(fetched.isSuspicious()).isFalse();
    }

    // ── Тест 8: Три типа — изолированные таблицы ─────────────────────────────

    @Test
    @DisplayName("Три типа анализа пишут в три разные таблицы, создают 3 Outbox-записи")
    void analyzeAllThreeTypes_writeToSeparateTablesAndOutbox() {
        transferService.analyzeCardTransfer(new BigDecimal("1000.00"), 601);
        transferService.analyzePhoneTransfer(new BigDecimal("2000.00"), 602);
        transferService.analyzeAccountTransfer(new BigDecimal("3000.00"), 603);

        assertThat(cardRepo.count()).isEqualTo(1);
        assertThat(phoneRepo.count()).isEqualTo(1);
        assertThat(accountRepo.count()).isEqualTo(1);

        List<OutboxEvent> events = toList(outboxRepository.findAll());
        assertThat(events).hasSize(3);
        assertThat(events.stream().map(OutboxEvent::getEventType).toList())
                .containsExactlyInAnyOrder(
                        "CardTransferAnalyzed",
                        "PhoneTransferAnalyzed",
                        "AccountTransferAnalyzed"
                );
    }

    // ── Тест 9: Граничное значение порога ─────────────────────────────────────

    @Test
    @DisplayName("Граничное значение: сумма ровно 10 000 — не блокируется (порог строго >)")
    void analyzeCardTransfer_exactThreshold_notBlocked() {
        SuspiciousCardTransferDto result =
                transferService.analyzeCardTransfer(new BigDecimal("10000.00"), 701);

        assertThat(result.isBlocked()).isFalse();
        assertThat(result.isSuspicious()).isFalse();
    }

    // ── Тест 10: Liquibase создала все таблицы ────────────────────────────────

    @Test
    @DisplayName("Все Liquibase-таблицы созданы и доступны через Spring Data JDBC")
    void liquibase_allRequiredTablesExist() {
        // Если любая таблица не создана Liquibase — count() бросит DataAccessException
        assertThat(cardRepo.count()).isGreaterThanOrEqualTo(0);
        assertThat(phoneRepo.count()).isGreaterThanOrEqualTo(0);
        assertThat(accountRepo.count()).isGreaterThanOrEqualTo(0);
        assertThat(outboxRepository.count()).isGreaterThanOrEqualTo(0);
    }

    // ── helper ────────────────────────────────────────────────────────────────

    private <T> List<T> toList(Iterable<T> iterable) {
        return StreamSupport.stream(iterable.spliterator(), false).toList();
    }
}
