package com.bank.publicinfo.service;

import com.bank.publicinfo.dto.BankDetailsDto;
import com.bank.publicinfo.entity.BankDetails;
import com.bank.publicinfo.exception.EntityNotFoundException;
import com.bank.publicinfo.exception.ValidationException;
import com.bank.publicinfo.mapper.BankDetailsMapper;
import com.bank.publicinfo.repository.BankDetailsRepository;
import com.bank.publicinfo.repository.CertificateRepository;
import com.bank.publicinfo.repository.LicenseRepository;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.InjectMock;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import org.assertj.core.api.Assertions;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты BankDetailsServiceImpl.
 * Репозитории и маппер — моки, реальная БД не нужна.
 */
@QuarkusTest
class BankDetailsServiceImplTest {

    @InjectMock
    BankDetailsRepository repository;

    @InjectMock
    LicenseRepository licenseRepo;

    @InjectMock
    CertificateRepository certRepo;

    @InjectMock
    BankDetailsMapper mapper;

    @Inject
    BankDetailsService service;

    private BankDetails entity;
    private BankDetailsDto dto;

    @BeforeEach
    void setUp() {
        entity = new BankDetails();
        entity.setId(1L); entity.setBik(44525225L);
        entity.setInn(7710140679L); entity.setKpp(771001001L);
        entity.setCorAccount(301018104000000225L);
        entity.setCity("Москва"); entity.setJointStockCompany("ПАО");
        entity.setName("Сбербанк");

        dto = new BankDetailsDto();
        dto.setId(1L); dto.setBik(44525225L);
        dto.setInn(7710140679L); dto.setKpp(771001001L);
        dto.setCorAccount(301018104000000225L);
        dto.setCity("Москва"); dto.setJointStockCompany("ПАО");
        dto.setName("Сбербанк");
    }

    // ── create ────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("create: null DTO → IllegalArgumentException")
    void create_nullDto_throws() {
        Assertions.assertThatThrownBy(() -> service.create(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be null");
    }

    @Test
    @DisplayName("create: валидный DTO → маппер и persist вызываются, возвращается DTO")
    void create_valid_persistsAndReturns() {
        when(mapper.toEntity(dto)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(dto);
        doNothing().when(repository).persist(any(BankDetails.class));

        BankDetailsDto result = service.create(dto);

        verify(repository).persist(entity);
        verify(mapper).toDto(entity);
        Assertions.assertThat(result.getName()).isEqualTo("Сбербанк");
    }

    // ── update ────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("update: null DTO → ValidationException")
    void update_nullDto_throws() {
        Assertions.assertThatThrownBy(() -> service.update(null))
                .isInstanceOf(ValidationException.class);
    }

    @Test
    @DisplayName("update: DTO без id → ValidationException")
    void update_noId_throws() {
        dto.setId(null);
        Assertions.assertThatThrownBy(() -> service.update(dto))
                .isInstanceOf(ValidationException.class);
    }

    @Test
    @DisplayName("update: несуществующий id → EntityNotFoundException")
    void update_notFound_throws() {
        when(repository.findByIdOptional(1L)).thenReturn(Optional.empty());
        Assertions.assertThatThrownBy(() -> service.update(dto))
                .isInstanceOf(EntityNotFoundException.class)
                .hasMessageContaining("not found");
    }

    @Test
    @DisplayName("update: найденный id → persist вызывается, возвращается DTO")
    void update_found_updatesAndReturns() {
        when(repository.findByIdOptional(1L)).thenReturn(Optional.of(entity));
        doNothing().when(mapper).updateFromDto(dto, entity);
        doNothing().when(repository).persist(entity);
        when(mapper.toDto(entity)).thenReturn(dto);

        BankDetailsDto result = service.update(dto);

        verify(mapper).updateFromDto(dto, entity);
        verify(repository).persist(entity);
        Assertions.assertThat(result).isNotNull();
    }

    // ── deleteById ────────────────────────────────────────────────────────────

    @Test
    @DisplayName("deleteById: null id → IllegalArgumentException")
    void deleteById_nullId_throws() {
        Assertions.assertThatThrownBy(() -> service.deleteById(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("deleteById: несуществующий id → EntityNotFoundException")
    void deleteById_notFound_throws() {
        when(repository.findByIdOptional(999L)).thenReturn(Optional.empty());
        Assertions.assertThatThrownBy(() -> service.deleteById(999L))
                .isInstanceOf(EntityNotFoundException.class);
    }

    @Test
    @DisplayName("deleteById: найденный id → удаляет лицензии, сертификаты, потом банк")
    void deleteById_found_deletesRelatedAndBank() {
        when(repository.findByIdOptional(1L)).thenReturn(Optional.of(entity));
        when(licenseRepo.deleteByBankDetailsId(1L)).thenReturn(0L);
        when(certRepo.deleteByBankDetailsId(1L)).thenReturn(0L);
        doNothing().when(repository).delete(entity);

        service.deleteById(1L);

        verify(licenseRepo).deleteByBankDetailsId(1L);
        verify(certRepo).deleteByBankDetailsId(1L);
        verify(repository).delete(entity);
    }

    // ── getById ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("getById: null id → IllegalArgumentException")
    void getById_nullId_throws() {
        Assertions.assertThatThrownBy(() -> service.getById(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("getById: не найден → EntityNotFoundException")
    void getById_notFound_throws() {
        when(repository.findByIdOptional(42L)).thenReturn(Optional.empty());
        Assertions.assertThatThrownBy(() -> service.getById(42L))
                .isInstanceOf(EntityNotFoundException.class)
                .hasMessageContaining("42");
    }

    @Test
    @DisplayName("getById: найден → возвращает DTO")
    void getById_found_returnsDto() {
        when(repository.findByIdOptional(1L)).thenReturn(Optional.of(entity));
        when(mapper.toDto(entity)).thenReturn(dto);

        BankDetailsDto result = service.getById(1L);
        Assertions.assertThat(result.getName()).isEqualTo("Сбербанк");
    }
}
