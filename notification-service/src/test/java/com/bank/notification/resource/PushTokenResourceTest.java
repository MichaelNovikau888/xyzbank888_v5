package com.bank.notification.resource;

import io.quarkus.test.junit.QuarkusTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Интеграционные тесты для REST-эндпоинтов notification-service.
 /
 * Quarkus DevServices поднимают PostgreSQL, Kafka и Redis автоматически.
 */
@QuarkusTest
class PushTokenResourceTest {

    // ── GET /q/health ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("health endpoint возвращает UP")
    void healthEndpoint_returnsUp() {
        given()
            .when()
                .get("/q/health")
            .then()
                .statusCode(200)
                .body("status", equalTo("UP"));
    }

    // ── GET /q/metrics ────────────────────────────────────────────────────────

    @Test
    @DisplayName("metrics endpoint экспортирует notification метрики")
    void metricsEndpoint_exposesNotificationMetrics() {
        given()
            .when()
                .get("/q/metrics")
            .then()
                .statusCode(200)
                .body(containsString("notification_emails_sent_total"))
                .body(containsString("notification_emails_failed_total"))
                .body(containsString("notification_idempotent_skipped_total"));
    }

    // ── POST /api/push-tokens ─────────────────────────────────────────────────

    @Test
    @DisplayName("POST /api/push-tokens без тела — 400")
    void registerPushToken_emptyBody_returns400() {
        given()
            .contentType("application/json")
            .body("{}")
            .when()
                .post("/api/push-tokens")
            .then()
                .statusCode(anyOf(equalTo(400), equalTo(422)));
    }
}
