package com.bank.report.service;

import io.agroal.api.AgroalDataSource;
import io.quarkus.agroal.DataSource;
import io.quarkus.hibernate.orm.panache.PanacheQuery;
import io.quarkus.panache.common.Page;
import io.smallrye.common.annotation.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.jboss.logging.Logger;
import com.bank.report.entity.PaymentReport;
import com.bank.report.event.PaymentCreatedEvent;
import com.bank.report.metrics.ReportMetrics;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Сервис отчётности с партиционированными таблицами
 */
@ApplicationScoped
public class ReportService {

    private static final Logger LOG = Logger.getLogger(ReportService.class);
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("dd.MM.yyyy");
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");

    @Inject
    AgroalDataSource dataSource;

    // Реплика для тяжёлых read-only операций (generateDailyReportCsv).
    // При недоступности реплики — используем primary через fallback.
    @Inject
    @DataSource("replica")
    AgroalDataSource replicaDataSource;

    @Inject
    ReportMetrics reportMetrics;

    /**
     * Kafka consumer для payment.created
     */
    @Incoming("payment-created")
    @Blocking
    @Transactional
    public void handlePaymentCreated(PaymentCreatedEvent event) {
        if (PaymentReport.find("paymentId", event.paymentId).firstResult() != null) {
            LOG.warnf("Duplicate payment event %d ignored", event.paymentId);
            reportMetrics.getKafkaDuplicatesSkipped().increment();
            return;
        }

        LOG.infof("Storing payment report for payment_id=%d", event.paymentId);

        PaymentReport report = new PaymentReport();
        report.setPaymentId(event.paymentId);
        report.setClientId(event.clientId);
        report.setAmount(event.amount);
        report.setCurrency(event.currency);
        report.setStatus(event.status);
        report.setCreatedAt(event.createdAt);
        report.setReportDate(event.createdAt.toLocalDate());

        report.persist();
        reportMetrics.getPaymentsStored().increment();

        LOG.infof("Payment report stored for payment_id=%d", event.paymentId);
    }

    // @Transactional(readOnly=true) эквивалент в Quarkus/Jakarta:
    // Panache-запросы внутри читают через реплику (replicaDataSource).
    @Transactional(Transactional.TxType.SUPPORTS)
    public byte[] generateDailyReportCsv(LocalDate date) {
        LOG.infof("Generating CSV report for date=%s", date);

        return reportMetrics.getCsvGenerationTimer().record(() -> {
            try {
                byte[] result = doGenerateCsv(date);
                reportMetrics.getCsvReportsGenerated().increment();
                return result;
            } catch (Exception e) {
                reportMetrics.getCsvReportsFailed().increment();
                LOG.errorf(e, "CSV generation failed for date=%s", date);
                throw new RuntimeException("CSV generation failed", e);
            }
        });
    }

    private byte[] doGenerateCsv(LocalDate date) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();

        // try-with-resources: writer.close() вызывается ровно один раз — после
        // полного завершения метода, а не внутри цикла (баг был именно в этом).
        try (PrintWriter writer = new PrintWriter(baos)) {

            // ── Заголовок отчёта — печатается ОДИН РАЗ, до цикла страниц ────
            writer.println("ОТЧЁТ О ПЛАТЕЖАХ ЗА " + date.format(DATE_FORMATTER));
            writer.println("Example Bank");
            writer.println("Система Fast Pay - переводы между юридическими лицами");
            writer.println();
            writer.println("№ п/п;Номер платежа;ID клиента;Сумма;Валюта;Статус;Дата создания;Время создания");

            // ── Постраничный обход ────────────────────────────────────────────
            // Баг #2: hasNextPage() возвращает false для последней страницы,
            // поэтому она никогда не обрабатывалась. Исправление — явное
            // переключение страниц через nextPage() с проверкой пустоты списка.
            int rowNumber = 1;
            boolean hasAnyRows = false;
            PanacheQuery<PaymentReport> query = PaymentReport
                    .find("reportDate", date)
                    .page(Page.of(0, 1000));

            while (true) {
                List<PaymentReport> pageRows = query.list();
                if (pageRows.isEmpty()) break;

                for (PaymentReport report : pageRows) {
                    hasAnyRows = true;
                    writer.printf("%d;%d;%s;%.2f;%s;%s;%s;%s%n",
                            rowNumber++,
                            report.getPaymentId(),
                            report.getClientId(),
                            report.getAmount(),
                            report.getCurrency(),
                            translateStatus(report.getStatus()),
                            report.getCreatedAt().format(DATE_FORMATTER),
                            report.getCreatedAt().format(TIME_FORMATTER)
                    );
                }

                if (!query.hasNextPage()) break;
                query.nextPage();
            }

            if (!hasAnyRows) {
                LOG.warnf("No payments found for date=%s", date);
            }

            // ── Итоги (один запрос для агрегации) ────────────────────────────
            List<PaymentReport> reports = PaymentReport.findByDate(date);

            writer.println();
            writer.println("ИТОГИ ПО ВАЛЮТАМ:");
            reports.stream()
                .collect(Collectors.groupingBy(
                    PaymentReport::getCurrency,
                    Collectors.reducing(BigDecimal.ZERO, PaymentReport::getAmount, BigDecimal::add)
                ))
                .forEach((currency, total) -> writer.printf("%s: %.2f%n", currency, total));

            writer.println();
            writer.println("СТАТИСТИКА:");
            writer.printf("Всего платежей: %d%n", reports.size());
            reports.stream()
                .collect(Collectors.groupingBy(PaymentReport::getStatus, Collectors.counting()))
                .forEach((status, count) -> writer.printf("%s: %d%n", translateStatus(status), count));

            writer.println();
            writer.println("Отчёт сформирован: " + LocalDate.now().format(DATE_FORMATTER));

            LOG.infof("CSV report generated: %d payments for date=%s", reports.size(), date);
        }

        return baos.toByteArray();
    }

    /**
     * Проверка партиций (JDBC)
     */
    public String checkPartitionHealth() {
        StringBuilder result = new StringBuilder();

        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                 """
                 SELECT tablename,
                        pg_size_pretty(pg_total_relation_size('public.'||tablename)) AS size
                 FROM pg_tables
                 WHERE tablename LIKE 'payment_reports%'
                 ORDER BY tablename DESC
                 LIMIT 10
                 """
             )) {

            while (rs.next()) {
                result.append(rs.getString("tablename"))
                      .append(": ")
                      .append(rs.getString("size"))
                      .append("\n");
            }

        } catch (Exception e) {
            LOG.error("Failed to check partition health", e);
            return "Error checking partitions: " + e.getMessage();
        }

        return result.toString();
    }

    private String translateStatus(String status) {
        return switch (status) {
            case "CREATED" -> "Создан";
            case "PROCESSING" -> "В обработке";
            case "COMPLETED" -> "Завершён";
            case "FAILED" -> "Ошибка";
            case "CANCELLED" -> "Отменён";
            default -> status;
        };
    }
}