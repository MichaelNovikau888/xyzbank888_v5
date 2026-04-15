package com.bank.report.resource;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Интеграционные тесты ReportResource.
 *
 * Quarkus DevServices автоматически поднимают:
 *   - PostgreSQL (Testcontainers) для quarkus-jdbc-postgresql
 *   - Kafka   (Testcontainers) для quarkus-messaging-kafka
 *
 * Никакого ручного docker-compose или @ClassRule не нужно.
 */
@QuarkusTest
class ReportResourceTest {

    private static final String TODAY = LocalDate.now()
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
    private static final String YESTERDAY = LocalDate.now().minusDays(1)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));

    // ── GET /api/reports/daily/{date} ─────────────────────────────────────

    @Test
    void getDailyReport_noData_returns200WithEmptyLikeCsv() {
        given()
            .when()
                .get("/api/reports/daily/" + TODAY)
            .then()
                .statusCode(200)
                .contentType("text/csv");
    }

    @Test
    void getDailyReport_invalidDateFormat_returns400() {
        given()
            .when()
                .get("/api/reports/daily/not-a-date")
            .then()
                .statusCode(400);
    }

    @Test
    void getDailyReport_futureDate_returns200() {
        String future = LocalDate.now().plusDays(7)
                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        given()
            .when()
                .get("/api/reports/daily/" + future)
            .then()
                .statusCode(200);
    }

    // ── GET /api/reports/health/partitions ────────────────────────────────

    @Test
    void partitionHealth_returns200() {
        given()
            .when()
                .get("/api/reports/health/partitions")
            .then()
                .statusCode(200)
                .body(notNullValue());
    }

    // ── GET /q/health (SmallRye Health) ──────────────────────────────────

    @Test
    void healthEndpoint_returns200() {
        given()
            .when()
                .get("/q/health")
            .then()
                .statusCode(200)
                .body("status", equalTo("UP"));
    }

    // ── GET /q/metrics (Prometheus) ───────────────────────────────────────

    @Test
    void metricsEndpoint_exposesReportMetrics() {
        given()
            .when()
                .get("/q/metrics")
            .then()
                .statusCode(200)
                .body(containsString("report_payments_stored_total"))
                .body(containsString("report_csv_generated_total"))
                .body(containsString("report_csv_failed_total"));
    }
}
