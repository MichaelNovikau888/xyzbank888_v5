package com.bank.profile.kafka;

import com.bank.profile.dto.AccountDetailsDto;
import com.bank.profile.entity.AccountDetails;
import com.bank.profile.kafka.consumer.AccountDetailsConsumer;
import com.bank.profile.kafka.producer.AccountDetailsProducer;
import com.bank.profile.metrics.ProfileMetrics;
import com.bank.profile.repository.AccountDetailsRepository;
import com.bank.profile.service.AccountDetailsService;
import io.micrometer.core.instrument.Counter;
import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты AccountDetailsConsumer.
 * Проверяем логику идемпотентности для операций create/update/delete.
 * AccountDetailsService, AccountDetailsRepository и ProfileMetrics — моки.
 */
@QuarkusTest
class AccountDetailsConsumerTest {

    @InjectMock
    AccountDetailsService accountDetailsService;

    @InjectMock
    AccountDetailsRepository accountDetailsRepository;

    @InjectMock
    AccountDetailsProducer accountDetailsProducer;

    @InjectMock
    ProfileMetrics metrics;

    @Inject
    AccountDetailsConsumer consumer;

    @BeforeEach
    void setUp() {
        Counter mockCounter = mock(Counter.class);
        when(metrics.getAccountDetailsCreated()).thenReturn(mockCounter);
        when(metrics.getAccountDetailsUpdated()).thenReturn(mockCounter);
        when(metrics.getAccountDetailsDeleted()).thenReturn(mockCounter);
        when(metrics.getAccountDetailsIdempotentSkipped()).thenReturn(mockCounter);
    }

    private AccountDetailsDto buildDto(Long id, Long accountId) {
        AccountDetailsDto dto = new AccountDetailsDto();
        dto.setId(id);
        dto.setAccountId(accountId);
        dto.setProfileId(1L);
        return dto;
    }

    // ── create ────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("create: новая запись (id не найден) — accountDetailsService.create вызывается")
    void create_newRecord_callsCreate() {
        AccountDetailsDto dto = buildDto(1L, 100L);
        when(accountDetailsRepository.findByIdOptional(1L)).thenReturn(Optional.empty());

        consumer.create(dto);

        verify(accountDetailsService).create(dto);
        verify(metrics.getAccountDetailsCreated()).increment();
    }

    @Test
    @DisplayName("create: id уже существует — accountDetailsService.create НЕ вызывается, skipped ++")
    void create_duplicateId_skips() {
        AccountDetailsDto dto = buildDto(2L, 200L);
        AccountDetails existing = new AccountDetails();
        when(accountDetailsRepository.findByIdOptional(2L)).thenReturn(Optional.of(existing));

        consumer.create(dto);

        verify(accountDetailsService, never()).create(any());
        verify(metrics.getAccountDetailsIdempotentSkipped()).increment();
    }

    @Test
    @DisplayName("create: id == null — accountDetailsService.create вызывается (нет ID для проверки)")
    void create_nullId_callsCreate() {
        AccountDetailsDto dto = buildDto(null, 300L);

        consumer.create(dto);

        verify(accountDetailsService).create(dto);
        verify(metrics.getAccountDetailsCreated()).increment();
    }

    // ── update ────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("update: запись существует — accountDetailsService.update вызывается")
    void update_exists_callsUpdate() {
        AccountDetailsDto dto = buildDto(10L, 1000L);
        AccountDetails existing = new AccountDetails();
        when(accountDetailsRepository.findByIdOptional(10L)).thenReturn(Optional.of(existing));

        consumer.update(dto);

        verify(accountDetailsService).update(10L, dto);
        verify(metrics.getAccountDetailsUpdated()).increment();
    }

    @Test
    @DisplayName("update: запись не найдена — accountDetailsService.update НЕ вызывается, skipped ++")
    void update_notFound_skips() {
        AccountDetailsDto dto = buildDto(11L, 1100L);
        when(accountDetailsRepository.findByIdOptional(11L)).thenReturn(Optional.empty());

        consumer.update(dto);

        verify(accountDetailsService, never()).update(any(), any());
        verify(metrics.getAccountDetailsIdempotentSkipped()).increment();
    }

    @Test
    @DisplayName("update: id == null — accountDetailsService.update НЕ вызывается, skipped ++")
    void update_nullId_skips() {
        AccountDetailsDto dto = buildDto(null, 1200L);

        consumer.update(dto);

        verify(accountDetailsService, never()).update(any(), any());
        verify(metrics.getAccountDetailsIdempotentSkipped()).increment();
    }

    // ── delete ────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("delete: запись существует — accountDetailsService.delete вызывается")
    void delete_exists_callsDelete() {
        AccountDetailsDto dto = buildDto(20L, 2000L);
        AccountDetails existing = new AccountDetails();
        when(accountDetailsRepository.findByIdOptional(20L)).thenReturn(Optional.of(existing));

        consumer.delete(dto);

        verify(accountDetailsService).delete(20L);
        verify(metrics.getAccountDetailsDeleted()).increment();
    }

    @Test
    @DisplayName("delete: запись уже удалена — accountDetailsService.delete НЕ вызывается, skipped ++")
    void delete_alreadyDeleted_skips() {
        AccountDetailsDto dto = buildDto(21L, 2100L);
        when(accountDetailsRepository.findByIdOptional(21L)).thenReturn(Optional.empty());

        consumer.delete(dto);

        verify(accountDetailsService, never()).delete(any());
        verify(metrics.getAccountDetailsIdempotentSkipped()).increment();
    }

    // ── get ───────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("get: вызывает accountDetailsService.get и отправляет ответ через producer")
    void get_callsServiceAndProducer() {
        AccountDetailsDto dto = buildDto(30L, 3000L);
        AccountDetailsDto response = buildDto(30L, 3000L);
        when(accountDetailsService.get(30L)).thenReturn(response);

        consumer.get(dto);

        verify(accountDetailsService).get(30L);
        verify(accountDetailsProducer).sendGetResponse(response);
    }
}
