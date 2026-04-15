package com.bank.history.kafka;

import com.bank.history.entity.History;
import com.bank.history.metrics.HistoryMetrics;
import com.bank.history.service.HistoryService;
import io.micrometer.core.instrument.Counter;
import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты HistoryKafkaListener.
 * Проверяем логику идемпотентности и маршрутизацию метрик.
 * HistoryService и HistoryMetrics — моки, Kafka не нужна.
 */
@QuarkusTest
class HistoryKafkaListenerTest {

    @InjectMock
    HistoryService historyService;

    @InjectMock
    HistoryMetrics historyMetrics;

    @Inject
    HistoryKafkaListener listener;

    @BeforeEach
    void setUp() {
        Counter mockCounter = mock(Counter.class);
        when(historyMetrics.getEventsSaved()).thenReturn(mockCounter);
        when(historyMetrics.getEventsIdempotentSkipped()).thenReturn(mockCounter);
        when(historyMetrics.getDlqEventsReceived()).thenReturn(mockCounter);
        when(historyMetrics.getAuditLogsReceived()).thenReturn(mockCounter);
        when(historyMetrics.getTransferEventsReceived()).thenReturn(mockCounter);
        when(historyMetrics.getAccountEventsReceived()).thenReturn(mockCounter);
        when(historyMetrics.getErrorLogsReceived()).thenReturn(mockCounter);
    }

    @Test
    @DisplayName("handleAuditLog: новое событие — saveHistory вызывается")
    void handleAuditLog_newEvent_callsSaveHistory() {
        when(historyService.existsByContentHash(anyString())).thenReturn(false);

        listener.handleAuditLog("{\"event\":\"audit\",\"id\":1}");

        verify(historyService).saveHistory(any(History.class));
        verify(historyMetrics.getEventsSaved()).increment();
    }

    @Test
    @DisplayName("handleAuditLog: дубль — saveHistory НЕ вызывается, skipped ++")
    void handleAuditLog_duplicate_skips() {
        when(historyService.existsByContentHash(anyString())).thenReturn(true);

        listener.handleAuditLog("{\"event\":\"audit\",\"id\":1}");

        verify(historyService, never()).saveHistory(any());
        verify(historyMetrics.getEventsIdempotentSkipped()).increment();
    }

    @Test
    @DisplayName("handleAuditLog: сохранённый History имеет serviceName=audit.logs")
    void handleAuditLog_persistsCorrectServiceName() {
        when(historyService.existsByContentHash(anyString())).thenReturn(false);

        listener.handleAuditLog("{\"event\":\"audit\"}");

        ArgumentCaptor<History> captor = ArgumentCaptor.forClass(History.class);
        verify(historyService).saveHistory(captor.capture());
        Assertions.assertThat(captor.getValue().getServiceName()).isEqualTo("audit.logs");
        Assertions.assertThat(captor.getValue().getEventType()).isEqualTo("AUDIT");
    }

    @Test
    @DisplayName("handleTransferEvent: serviceName=transfer-service, eventType=TRANSFER")
    void handleTransferEvent_newEvent_correctServiceName() {
        when(historyService.existsByContentHash(anyString())).thenReturn(false);

        listener.handleTransferEvent("{\"transferId\":42}");

        ArgumentCaptor<History> captor = ArgumentCaptor.forClass(History.class);
        verify(historyService).saveHistory(captor.capture());
        Assertions.assertThat(captor.getValue().getServiceName()).isEqualTo("transfer-service");
        Assertions.assertThat(captor.getValue().getEventType()).isEqualTo("TRANSFER");
    }

    @Test
    @DisplayName("handleAccountEvent: serviceName=account-service, eventType=ACCOUNT")
    void handleAccountEvent_newEvent_correctServiceName() {
        when(historyService.existsByContentHash(anyString())).thenReturn(false);

        listener.handleAccountEvent("{\"accountId\":7}");

        ArgumentCaptor<History> captor = ArgumentCaptor.forClass(History.class);
        verify(historyService).saveHistory(captor.capture());
        Assertions.assertThat(captor.getValue().getServiceName()).isEqualTo("account-service");
        Assertions.assertThat(captor.getValue().getEventType()).isEqualTo("ACCOUNT");
    }

    @Test
    @DisplayName("handleErrorLog: serviceName=error, eventType=ERROR")
    void handleErrorLog_newEvent_correctServiceName() {
        when(historyService.existsByContentHash(anyString())).thenReturn(false);

        listener.handleErrorLog("{\"error\":\"NullPointerException\"}");

        ArgumentCaptor<History> captor = ArgumentCaptor.forClass(History.class);
        verify(historyService).saveHistory(captor.capture());
        Assertions.assertThat(captor.getValue().getServiceName()).isEqualTo("error");
        Assertions.assertThat(captor.getValue().getEventType()).isEqualTo("ERROR");
    }

    @Test
    @DisplayName("handleAuditLogDlq: DLQ событие — dlqEventsReceived ++, saveHistory вызывается")
    void handleAuditLogDlq_incrementsDlqCounter() {
        when(historyService.existsByContentHash(anyString())).thenReturn(false);

        listener.handleAuditLogDlq("{\"dlq\":true}");

        verify(historyMetrics.getDlqEventsReceived()).increment();
        verify(historyService).saveHistory(any(History.class));
    }

    @Test
    @DisplayName("handleAuditLogDlq: дубль DLQ — saveHistory не вызывается")
    void handleAuditLogDlq_duplicate_skips() {
        when(historyService.existsByContentHash(anyString())).thenReturn(true);

        listener.handleAuditLogDlq("{\"dlq\":true}");

        verify(historyService, never()).saveHistory(any());
    }

    @Test
    @DisplayName("Одинаковый payload дважды — saveHistory вызывается только один раз")
    void samePayloadTwice_savedOnlyOnce() {
        String payload = "{\"event\":\"audit\",\"id\":100}";

        when(historyService.existsByContentHash(anyString())).thenReturn(false);
        listener.handleAuditLog(payload);

        when(historyService.existsByContentHash(anyString())).thenReturn(true);
        listener.handleAuditLog(payload);

        verify(historyService, times(1)).saveHistory(any());
    }
}
