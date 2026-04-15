package com.bank.history.resource;

import com.bank.history.entity.History;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Интеграционные тесты REST-эндпоинтов HistoryResource.
 /
 * Поднимается полный @QuarkusTest-контекст с H2 (профиль %test).
 * Kafka-каналы заменены на smallrye-in-memory (см. application.properties).
 * Реальная БД не нужна — H2 in-memory с drop-and-create.
 */
@QuarkusTest
class HistoryResourceTest {

    @Transactional
    void persist(History h) {
        History.persist(h);
    }

    private History buildHistory(String service, String type, String hash) {
        History h = new History();
        h.setServiceName(service);
        h.setEventType(type);
        h.setEventData("{\"payload\":\"test\"}");
        h.setContentHash(hash);
        h.setCreatedAt(LocalDateTime.now());
        return h;
    }

    @BeforeEach
    @Transactional
    void cleanDb() {
        History.deleteAll();
    }

    // ── GET /api/history ──────────────────────────────────────────────────────

    @Test
    @DisplayName("GET /api/history — 200 с пустым контентом если БД пуста")
    void getAll_emptyDb_returns200() {
        given()
            .when().get("/api/history")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(0))
                .body("content", hasSize(0));
    }

    @Test
    @DisplayName("GET /api/history — возвращает сохранённые события")
    void getAll_withData_returnsEvents() {
        persist(buildHistory("transfer-service", "TRANSFER", "hash-t1"));
        persist(buildHistory("account-service",  "ACCOUNT",  "hash-a1"));

        given()
            .when().get("/api/history")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(2))
                .body("content", hasSize(2));
    }

    @Test
    @DisplayName("GET /api/history?page=0&size=1 — пагинация работает")
    void getAll_pagination_returnsOnePage() {
        persist(buildHistory("svc", "TYPE", "hash-p1"));
        persist(buildHistory("svc", "TYPE", "hash-p2"));

        given()
            .queryParam("page", 0)
            .queryParam("size", 1)
            .when().get("/api/history")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(2))
                .body("totalPages",    equalTo(2))
                .body("content",       hasSize(1));
    }

    @Test
    @DisplayName("GET /api/history?page=-1 — 400 Bad Request")
    void getAll_negativePageParam_returns400() {
        given()
            .queryParam("page", -1)
            .when().get("/api/history")
            .then()
                .statusCode(400);
    }

    @Test
    @DisplayName("GET /api/history?size=0 — 400 Bad Request")
    void getAll_zeroSize_returns400() {
        given()
            .queryParam("size", 0)
            .when().get("/api/history")
            .then()
                .statusCode(400);
    }

    // ── GET /api/history/service/{name} ───────────────────────────────────────

    @Test
    @DisplayName("GET /api/history/service/transfer-service — только события этого сервиса")
    void getByService_filtersCorrectly() {
        persist(buildHistory("transfer-service", "TRANSFER", "hash-s1"));
        persist(buildHistory("account-service",  "ACCOUNT",  "hash-s2"));

        given()
            .when().get("/api/history/service/transfer-service")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(1))
                .body("content[0].serviceName", equalTo("transfer-service"));
    }

    @Test
    @DisplayName("GET /api/history/service/unknown — пустой список")
    void getByService_unknown_returnsEmpty() {
        given()
            .when().get("/api/history/service/no-such-service")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(0));
    }

    // ── GET /api/history/type/{eventType} ─────────────────────────────────────

    @Test
    @DisplayName("GET /api/history/type/TRANSFER — только TRANSFER-события")
    void getByType_filtersCorrectly() {
        persist(buildHistory("transfer-service", "TRANSFER", "hash-ty1"));
        persist(buildHistory("audit",            "AUDIT",    "hash-ty2"));

        given()
            .when().get("/api/history/type/TRANSFER")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(1))
                .body("content[0].eventType", equalTo("TRANSFER"));
    }

    // ── GET /api/history/transfer/{id} ────────────────────────────────────────

    @Test
    @DisplayName("GET /api/history/transfer/999 — пустой список для несуществующего ID")
    void getByTransferId_unknownId_returnsEmpty() {
        given()
            .when().get("/api/history/transfer/999")
            .then()
                .statusCode(200)
                .body("totalElements", equalTo(0));
    }

    // ── /q/health ─────────────────────────────────────────────────────────────

    @Test
    @DisplayName("GET /q/health — UP")
    void healthEndpoint_returnsUp() {
        given()
            .when().get("/q/health")
            .then()
                .statusCode(200)
                .body("status", equalTo("UP"));
    }

    // ── /q/metrics ────────────────────────────────────────────────────────────

    @Test
    @DisplayName("GET /q/metrics — содержит history метрики")
    void metricsEndpoint_exposesHistoryCounters() {
        given()
            .when().get("/q/metrics")
            .then()
                .statusCode(200)
                .body(containsString("history_events_saved_total"))
                .body(containsString("history_idempotent_skipped_total"));
    }
}
