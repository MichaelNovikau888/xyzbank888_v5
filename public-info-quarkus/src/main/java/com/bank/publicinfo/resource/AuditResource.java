package com.bank.publicinfo.resource;

import com.bank.publicinfo.dto.AuditDto;
import com.bank.publicinfo.dto.PagedResponse;
import com.bank.publicinfo.service.AuditService;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import org.eclipse.microprofile.openapi.annotations.tags.Tag;

@Path("/api/public-info/audits")
@Produces(MediaType.APPLICATION_JSON)
@Tag(name = "Audit", description = "Аудит операций")
public class AuditResource {

    @Inject AuditService service;

    @GET
    public PagedResponse<AuditDto> getAll(
            @QueryParam("page") @DefaultValue("0") int page,
            @QueryParam("size") @DefaultValue("20") int size) {
        return service.getAll(page, size);
    }

    @GET @Path("/{id}")
    public AuditDto getById(@PathParam("id") Long id) { return service.getById(id); }
}
