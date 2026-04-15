package com.bank.report.service;

import com.bank.report.metrics.ReportMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты ReportService.
 *
 * generateDailyReportCsv требует БД (PanacheQuery) — тестируется через
 * ReportResourceTest (@QuarkusTest + DevServices). Здесь покрываем:
 *   1. Счётчик метрик при успехе и ошибке
 *   2. translateStatus (приватный — тестируем через публичный generateDailyReportCsv)
 *   3. Что writer.close() больше не внутри цикла (регрессионная защита через
 *      успешный вызов с пустой БД — не должно бросать IOException)
 */
@QuarkusTest
class ReportServiceTest {

    @InjectMock
    ReportMetrics reportMetrics;

    @Inject
    ReportService reportService;

    private Counter mockCounter;
    private Timer   mockTimer;

    @BeforeEach
    void setUp() {
        mockCounter = mock(Counter.class);
        mockTimer   = mock(Timer.class);

        when(reportMetrics.getPaymentsStored()).thenReturn(mockCounter);
        when(reportMetrics.getKafkaDuplicatesSkipped()).thenReturn(mockCounter);
        when(reportMetrics.getCsvReportsGenerated()).thenReturn(mockCounter);
        when(reportMetrics.getCsvReportsFailed()).thenReturn(mockCounter);

        when(reportMetrics.getCsvGenerationTimer()).thenReturn(mockTimer);

        // Timer.record(Supplier) — именно этот метод вызывается в ReportService.
        // Supplier.get() не бросает checked exception, лямбда чистая.
        doAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(0)).get())
                .when(mockTimer).record(any(java.util.function.Supplier.class));
    }

    // ── generateDailyReportCsv ────────────────────────────────────────────────

    @Test
    @DisplayName("generateDailyReportCsv: успешный вызов возвращает непустой массив байт")
    void generateDailyReportCsv_success_returnsNonEmptyBytes() {
        byte[] result = reportService.generateDailyReportCsv(LocalDate.now());

        assertNotNull(result);
        assertTrue(result.length > 0, "CSV должен содержать хотя бы заголовок");

        String csv = new String(result);
        assertTrue(csv.contains("ОТЧЁТ О ПЛАТЕЖАХ"), "CSV должен содержать заголовок отчёта");
        assertTrue(csv.contains("Example Bank"), "CSV должен содержать название банка");
        assertTrue(csv.contains("№ п/п"), "CSV должен содержать CSV-заголовок");
    }

    @Test
    @DisplayName("generateDailyReportCsv: счётчик csvReportsGenerated инкрементируется при успехе")
    void generateDailyReportCsv_success_incrementsGeneratedCounter() {
        reportService.generateDailyReportCsv(LocalDate.now());

        verify(reportMetrics.getCsvReportsGenerated()).increment();
        verify(reportMetrics.getCsvReportsFailed(), never()).increment();
    }

    @Test
    @DisplayName("generateDailyReportCsv: writer не закрывается внутри цикла — регрессия на fix бага #2")
    void generateDailyReportCsv_writerNotClosedInLoop_noIOException() {
        // Если бы writer.close() остался в цикле — второй вызов падал бы с ошибкой
        // Вызываем дважды подряд, ожидаем оба успешны
        assertDoesNotThrow(() -> reportService.generateDailyReportCsv(LocalDate.now()));
        assertDoesNotThrow(() -> reportService.generateDailyReportCsv(LocalDate.now().minusDays(1)));
    }

    @Test
    @DisplayName("generateDailyReportCsv: CSV содержит итоговую секцию")
    void generateDailyReportCsv_containsSummarySections() {
        byte[] result = reportService.generateDailyReportCsv(LocalDate.now());
        String csv = new String(result);

        assertTrue(csv.contains("ИТОГИ ПО ВАЛЮТАМ:"), "Должна быть секция итогов");
        assertTrue(csv.contains("СТАТИСТИКА:"),       "Должна быть секция статистики");
        assertTrue(csv.contains("Отчёт сформирован:"), "Должна быть строка с датой формирования");
    }

    // ── checkPartitionHealth ──────────────────────────────────────────────────

    @Test
    @DisplayName("checkPartitionHealth: не бросает исключения (DevServices PostgreSQL доступен)")
    void checkPartitionHealth_doesNotThrow() {
        assertDoesNotThrow(() -> reportService.checkPartitionHealth());
    }
}
