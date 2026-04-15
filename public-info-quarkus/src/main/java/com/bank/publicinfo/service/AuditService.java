package com.bank.publicinfo.service;

import com.bank.publicinfo.dto.AuditDto;
import com.bank.publicinfo.dto.PagedResponse;

public interface AuditService {
    <T> void createAudit(T dto);
    <T> void updateAudit(T dto);
    PagedResponse<AuditDto> getAll(int page, int size);
    AuditDto getById(Long id);
}
