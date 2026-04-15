package com.bank.history.service;

import com.bank.history.dto.HistoryDto;
import com.bank.history.dto.PagedResponse;
import com.bank.history.entity.History;
import com.bank.history.mapper.HistoryMapper;
import com.bank.history.repository.HistoryRepository;
import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты HistoryServiceImpl.
 * CDI-контекст поднимается, но репозиторий и маппер — моки.
 */
@QuarkusTest
class HistoryServiceImplTest {

    @InjectMock
    HistoryRepository historyRepository;

    @InjectMock
    HistoryMapper historyMapper;

    @Inject
    HistoryService historyService;

    private History buildHistory(Long id, String service, String type, String hash) {
        History h = new History();
        h.setId(id);
        h.setServiceName(service);
        h.setEventType(type);
        h.setEventData("{\"id\":" + id + "}");
        h.setContentHash(hash);
        h.setCreatedAt(LocalDateTime.now());
        return h;
    }

    private HistoryDto buildDto(Long id, String service, String type) {
        HistoryDto dto = new HistoryDto();
        dto.setId(id);
        dto.setServiceName(service);
        dto.setEventType(type);
        return dto;
    }

    // ── saveHistory ───────────────────────────────────────────────────────────

    @Test
    @DisplayName("saveHistory: вызывает persist на репозиторий")
    void saveHistory_callsPersist() {
        History history = buildHistory(1L, "transfer-service", "TRANSFER", "abc123");
        doNothing().when(historyRepository).persist(any(History.class));

        historyService.saveHistory(history);

        verify(historyRepository).persist(history);
    }

    // ── existsByContentHash ───────────────────────────────────────────────────

    @Test
    @DisplayName("existsByContentHash: возвращает true если хэш найден")
    void existsByContentHash_true_whenFound() {
        when(historyRepository.findByContentHash("abc123"))
                .thenReturn(Optional.of(buildHistory(1L, "svc", "TYPE", "abc123")));

        Assertions.assertThat(historyService.existsByContentHash("abc123")).isTrue();
    }

    @Test
    @DisplayName("existsByContentHash: возвращает false если хэш не найден")
    void existsByContentHash_false_whenNotFound() {
        when(historyRepository.findByContentHash("unknown")).thenReturn(Optional.empty());

        Assertions.assertThat(historyService.existsByContentHash("unknown")).isFalse();
    }

    // ── Валидация пагинации ───────────────────────────────────────────────────

    @Test
    @DisplayName("getAuditHistory: page < 0 — IllegalArgumentException")
    void getAuditHistory_negativePage_throws() {
        Assertions.assertThatThrownBy(() -> historyService.getAuditHistory(-1, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Page index must not be less than zero");
    }

    @Test
    @DisplayName("getAuditHistory: size = 0 — IllegalArgumentException")
    void getAuditHistory_zeroSize_throws() {
        Assertions.assertThatThrownBy(() -> historyService.getAuditHistory(0, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Page size must not be less than one");
    }

    @Test
    @DisplayName("getAuditHistory: size > 200 — IllegalArgumentException")
    void getAuditHistory_oversizedPage_throws() {
        Assertions.assertThatThrownBy(() -> historyService.getAuditHistory(0, 201))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Page size must not exceed 200");
    }

    @Test
    @DisplayName("getAuditHistoryByServiceName: page < 0 — IllegalArgumentException")
    void getByServiceName_negativePage_throws() {
        Assertions.assertThatThrownBy(() -> historyService.getAuditHistoryByServiceName("svc", -1, 20))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("getAuditHistoryByEventType: size > 200 — IllegalArgumentException")
    void getByEventType_oversizedPage_throws() {
        Assertions.assertThatThrownBy(() -> historyService.getAuditHistoryByEventType("TRANSFER", 0, 201))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("getAuditHistoryByTransferId: null ID — IllegalArgumentException")
    void getByTransferId_nullId_throws() {
        Assertions.assertThatThrownBy(() -> historyService.getAuditHistoryByTransferId(null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("transferAuditId cannot be null");
    }
}
