package com.bank.history.service;

import com.bank.history.dto.HistoryDto;
import com.bank.history.dto.PagedResponse;
import com.bank.history.entity.History;
import com.bank.history.mapper.HistoryMapper;
import com.bank.history.repository.HistoryRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityNotFoundException;
import jakarta.transaction.Transactional;
import org.jboss.logging.Logger;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Реализация сервиса истории событий.
 /
 * Ключевые отличия от Spring-варианта:
 * - @Service → @ApplicationScoped  (CDI-скоп)
 * - @Autowired → @Inject
 * - Spring Data Pageable → ручная пагинация через Panache .page(page, size)
 * - @Transactional — jakarta.transaction.Transactional (не Spring)
 */
@ApplicationScoped
public class HistoryServiceImpl implements HistoryService {

    private static final Logger log = Logger.getLogger(HistoryServiceImpl.class);

    @Inject
    HistoryRepository historyRepository;

    @Inject
    HistoryMapper historyMapper;

    @Override
    @Transactional
    public void saveHistory(History history) {
        historyRepository.persist(history);
        log.infof("History saved: id=%d, service=%s, type=%s",
                history.getId(), history.getServiceName(), history.getEventType());
    }

    @Override
    public boolean existsByContentHash(String contentHash) {
        return historyRepository.findByContentHash(contentHash).isPresent();
    }

    /**
     * Постраничный вывод всей истории, отсортированной по дате (новые первые).
     /
     * В Spring Data: historyRepository.findAll(pageable)
     * В Panache: find("ORDER BY createdAt DESC").page(page, size)
     */
    @Override
    public PagedResponse<HistoryDto> getAuditHistory(int page, int size) {
        validatePagination(page, size);

        List<HistoryDto> content = historyRepository
                .find("ORDER BY createdAt DESC")
                .page(page, size)
                .list()
                .stream()
                .map(historyMapper::toDto)
                .collect(Collectors.toList());

        long total = historyRepository.count();
        log.debugf("getAuditHistory: page=%d, size=%d, total=%d", page, size, total);
        return new PagedResponse<>(content, page, size, total);
    }

    @Override
    public PagedResponse<HistoryDto> getAuditHistoryByServiceName(String serviceName, int page, int size) {
        validatePagination(page, size);
        if (serviceName == null || serviceName.isBlank()) {
            throw new IllegalArgumentException("Service name must not be blank");
        }

        long total = historyRepository.count("serviceName", serviceName);
        if (total == 0) {
            throw new EntityNotFoundException("No history found for service: " + serviceName);
        }

        List<HistoryDto> content = historyRepository
                .find("serviceName = ?1 ORDER BY createdAt DESC", serviceName)
                .page(page, size)
                .list()
                .stream()
                .map(historyMapper::toDto)
                .collect(Collectors.toList());

        return new PagedResponse<>(content, page, size, total);
    }

    @Override
    public PagedResponse<HistoryDto> getAuditHistoryByEventType(String eventType, int page, int size) {
        validatePagination(page, size);
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("Event type must not be blank");
        }

        long total = historyRepository.count("eventType", eventType);
        if (total == 0) {
            throw new EntityNotFoundException("No history found for event type: " + eventType);
        }

        List<HistoryDto> content = historyRepository
                .find("eventType = ?1 ORDER BY createdAt DESC", eventType)
                .page(page, size)
                .list()
                .stream()
                .map(historyMapper::toDto)
                .collect(Collectors.toList());

        return new PagedResponse<>(content, page, size, total);
    }

    @Override
    public PagedResponse<HistoryDto> getAuditHistoryByTransferId(Long transferAuditId, int page, int size) {
        validatePagination(page, size);

        if (transferAuditId == null) {
            throw new IllegalArgumentException("transferAuditId cannot be null");
        }

        long total = historyRepository.count("transferAuditId", transferAuditId);
        if (total == 0) {
            throw new EntityNotFoundException("No history found for transferAuditId: " + transferAuditId);
        }

        List<HistoryDto> content = historyRepository
                .find("transferAuditId = ?1 ORDER BY createdAt DESC", transferAuditId)
                .page(page, size)
                .list()
                .stream()
                .map(historyMapper::toDto)
                .collect(Collectors.toList());

        return new PagedResponse<>(content, page, size, total);
    }

    private void validatePagination(int page, int size) {
        if (page < 0) throw new IllegalArgumentException("Page index must not be less than zero");
        if (size < 1) throw new IllegalArgumentException("Page size must not be less than one");
        if (size > 200) throw new IllegalArgumentException("Page size must not exceed 200");
    }
}
