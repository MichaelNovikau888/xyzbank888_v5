package com.bank.report.resource;

import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.jboss.resteasy.reactive.RestQuery;
import com.bank.report.service.ReportService;

import java.time.LocalDate;

/**
 * REST API для отчётов
 */
@Path("/api/v1/reports")
public class ReportResource {

    @Inject
    ReportService reportService;

    /**
     * Генерация CSV-отчёта за дату
     * GET /api/v1/reports/daily?date=2024-12-08
     */
    @GET
    @Path("/daily")
    @Produces("text/csv")
    public Response generateDailyReport(@RestQuery LocalDate date) {

        byte[] csvData = reportService.generateDailyReportCsv(date);

        String filename = "payment_report_" + date + ".csv";

        return Response.ok(csvData)
            .header("Content-Disposition", "attachment; filename=\"" + filename + "\"")
            .build();
    }

    /**
     * Проверка здоровья партиций
     * GET /api/v1/reports/partitions/health
     */
    @GET
    @Path("/partitions/health")
    @Produces(MediaType.TEXT_PLAIN)
    public Response checkPartitionHealth() {
        String health = reportService.checkPartitionHealth();
        return Response.ok(health).build();
    }
}