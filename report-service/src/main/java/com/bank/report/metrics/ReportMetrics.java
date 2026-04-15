package com.bank.report.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Бизнес-метрики report-service.
 *
 * Ключевые алерты:
 *   WARNING: rate(report_csv_generated_total[5m]) == 0 при наличии запросов
 *            — генерация отчётов сломана
 *   WARNING: rate(report_kafka_duplicate_total[5m]) > 10
 *            — много дублей из Kafka (проблема с upstream outbox)
 *   INFO:    report_csv_generation_seconds p99 > 10s
 *            — генерация CSV медленная, возможно нужна партиция или индекс
 */
@ApplicationScoped
public class ReportMetrics {

    @Inject
    MeterRegistry registry;

    private Counter paymentsStored;
    private Counter kafkaDuplicatesSkipped;
    private Counter csvReportsGenerated;
    private Counter csvReportsFailed;
    private Timer csvGenerationTimer;

    @PostConstruct
    void init() {
        this.paymentsStored = Counter.builder("report_payments_stored_total")
                .description("Payment events successfully stored in report DB")
                .register(registry);

        this.kafkaDuplicatesSkipped = Counter.builder("report_kafka_duplicate_total")
                .description("Duplicate payment Kafka events skipped by idempotency guard")
                .register(registry);

        this.csvReportsGenerated = Counter.builder("report_csv_generated_total")
                .description("CSV daily reports successfully generated")
                .register(registry);

        this.csvReportsFailed = Counter.builder("report_csv_failed_total")
                .description("CSV report generation failures")
                .register(registry);

        this.csvGenerationTimer = Timer.builder("report_csv_generation_seconds")
                .description("Time to generate a CSV daily report")
                .publishPercentiles(0.50, 0.95, 0.99)
                .register(registry);
    }

    public Counter getPaymentsStored()          { return paymentsStored; }
    public Counter getKafkaDuplicatesSkipped()  { return kafkaDuplicatesSkipped; }
    public Counter getCsvReportsGenerated()     { return csvReportsGenerated; }
    public Counter getCsvReportsFailed()        { return csvReportsFailed; }
    public Timer   getCsvGenerationTimer()      { return csvGenerationTimer; }
}
