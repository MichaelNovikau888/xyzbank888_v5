package com.bank.transfer.unit;

import com.bank.transfer.dto.AccountTransferDto;
import com.bank.transfer.dto.AuditDto;
import com.bank.transfer.dto.CardTransferDto;
import com.bank.transfer.dto.PhoneTransferDto;
import com.bank.transfer.entity.Audit;
import com.bank.transfer.exception.KafkaErrorPublisher;
import com.bank.transfer.kafka.TransferProducer;
import com.bank.transfer.mapper.AuditMapper;
import com.bank.transfer.repository.AuditRepository;
import com.bank.transfer.service.AuditServiceImpl;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class AuditServiceImplTest {

    @Mock
    private AuditRepository auditRepository;

    @Mock
    private AuditMapper auditMapper;

    @Mock
    private KafkaErrorPublisher errorPublisher;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private TransferProducer transferProducer;

    @InjectMocks
    private AuditServiceImpl auditService;

    private Audit audit;
    private AuditDto auditDto;
    private AccountTransferDto accountTransferDto;
    private CardTransferDto cardTransferDto;
    private PhoneTransferDto phoneTransferDto;

    @BeforeEach
    void setUp() {
        audit = createAudit();
        auditDto = createAuditDto();
        accountTransferDto = createAccountTransferDto();
        cardTransferDto = createCardTransferDto();
        phoneTransferDto = createPhoneTransferDto();
    }

    private Audit createAudit() {
        Audit audit = new Audit();
        audit.setId(TestConstants.ID);
        audit.setOperationType(TestConstants.OPERATION_TYPE_CREATE);
        audit.setEntityType(TestConstants.ENTITY_TYPE_PHONE_TRANSFER);
        audit.setEntityJson("{\"phoneNumber\":" + TestConstants.PHONE_NUMBER + "}");
        audit.setCreatedBy(TestConstants.SYSTEM_USER);
        audit.setCreatedAt(LocalDateTime.now());
        return audit;
    }

    private AuditDto createAuditDto() {
        AuditDto auditDto = new AuditDto();
        auditDto.setId(TestConstants.ID);
        auditDto.setOperationType(TestConstants.OPERATION_TYPE_CREATE);
        auditDto.setEntityType(TestConstants.ENTITY_TYPE_PHONE_TRANSFER);
        auditDto.setEntityJson("{\"phoneNumber\":" + TestConstants.PHONE_NUMBER + "}");
        auditDto.setCreatedBy(TestConstants.SYSTEM_USER);
        auditDto.setCreatedAt(LocalDateTime.now());
        return auditDto;
    }

    private AccountTransferDto createAccountTransferDto() {
        AccountTransferDto dto = new AccountTransferDto();
        dto.setId(TestConstants.ID);
        dto.setAccountNumber(TestConstants.ACCOUNT_NUMBER);
        dto.setAmount(TestConstants.AMOUNT);
        dto.setAccountDetailsId(TestConstants.ACCOUNT_DETAILS_ID);
        return dto;
    }

    private CardTransferDto createCardTransferDto() {
        CardTransferDto dto = new CardTransferDto();
        dto.setId(TestConstants.ID);
        dto.setCardNumber(TestConstants.CARD_NUMBER);
        dto.setAmount(TestConstants.AMOUNT);
        dto.setAccountDetailsId(TestConstants.ACCOUNT_DETAILS_ID);
        return dto;
    }

    private PhoneTransferDto createPhoneTransferDto() {
        PhoneTransferDto dto = new PhoneTransferDto();
        dto.setId(TestConstants.ID);
        dto.setPhoneNumber(TestConstants.PHONE_NUMBER);
        dto.setAmount(TestConstants.AMOUNT);
        dto.setAccountDetailsId(TestConstants.ACCOUNT_DETAILS_ID);
        return dto;
    }

    @Test
    void getAuditHistory_success() {
        when(auditRepository.findAll()).thenReturn(List.of(audit));
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        List<AuditDto> result = auditService.getAuditHistory();

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(auditDto.getOperationType(), result.get(0).getOperationType());
        assertEquals(auditDto.getEntityType(), result.get(0).getEntityType());
        verify(auditRepository).findAll();
        verify(auditMapper).toDto(audit);
        verifyNoInteractions(errorPublisher, transferProducer);
        verifyNoMoreInteractions(errorPublisher, transferProducer);
    }

    @Test
    void getAuditHistory_repositoryThrowsException() {
        when(auditRepository.findAll()).thenThrow(new RuntimeException("Database error"));

        RuntimeException thrown = assertThrows(RuntimeException.class, () -> auditService.getAuditHistory());

        assertEquals("Failed to retrieve audit history", thrown.getMessage());
        verify(errorPublisher).publish(any(RuntimeException.class), eq(null));
        verify(auditRepository).findAll();
        verifyNoInteractions(auditMapper, transferProducer);
    }

    @Test
    void auditAccountTransfer_success() throws JsonProcessingException {
        when(objectMapper.writeValueAsString(accountTransferDto)).thenReturn("{\"accountNumber\":\"" + TestConstants.ACCOUNT_NUMBER + "\"}");
        when(auditMapper.toEntity(any(AuditDto.class))).thenReturn(audit);
        when(auditRepository.save(audit)).thenReturn(audit);
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        auditService.auditAccountTransfer(accountTransferDto);

        verify(objectMapper).writeValueAsString(accountTransferDto);
        verify(auditMapper).toEntity(any(AuditDto.class));
        verify(auditRepository).save(audit);
        verify(auditMapper).toDto(audit);
        verify(transferProducer).sendAuditHistory(auditDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditAccountTransfer_jsonProcessingException() throws JsonProcessingException {
        when(objectMapper.writeValueAsString(accountTransferDto)).thenThrow(new JsonProcessingException("Serialization error") {
        });
        when(auditMapper.toEntity(any(AuditDto.class))).thenReturn(audit);
        when(auditRepository.save(audit)).thenReturn(audit);
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        auditService.auditAccountTransfer(accountTransferDto);

        verify(objectMapper).writeValueAsString(accountTransferDto);
        verify(auditMapper).toEntity(any(AuditDto.class));
        verify(auditRepository).save(audit);
        verify(auditMapper).toDto(audit);
        verify(transferProducer).sendAuditHistory(auditDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditCardTransfer_success() throws JsonProcessingException {
        when(objectMapper.writeValueAsString(cardTransferDto)).thenReturn("{\"cardNumber\":" + TestConstants.CARD_NUMBER + "}");
        when(auditMapper.toEntity(any(AuditDto.class))).thenReturn(audit);
        when(auditRepository.save(audit)).thenReturn(audit);
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        auditService.auditCardTransfer(cardTransferDto);

        verify(objectMapper).writeValueAsString(cardTransferDto);
        verify(auditMapper).toEntity(any(AuditDto.class));
        verify(auditRepository).save(audit);
        verify(auditMapper).toDto(audit);
        verify(transferProducer).sendAuditHistory(auditDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditCardTransfer_jsonProcessingException() throws JsonProcessingException {
        when(objectMapper.writeValueAsString(cardTransferDto)).thenThrow(new JsonProcessingException("Serialization error") {
        });
        when(auditMapper.toEntity(any(AuditDto.class))).thenReturn(audit);
        when(auditRepository.save(audit)).thenReturn(audit);
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        auditService.auditCardTransfer(cardTransferDto);

        verify(objectMapper).writeValueAsString(cardTransferDto);
        verify(auditMapper).toEntity(any(AuditDto.class));
        verify(auditRepository).save(audit);
        verify(auditMapper).toDto(audit);
        verify(transferProducer).sendAuditHistory(auditDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditPhoneTransfer_success() throws JsonProcessingException {
        when(objectMapper.writeValueAsString(phoneTransferDto)).thenReturn("{\"phoneNumber\":" + TestConstants.PHONE_NUMBER + "}");
        when(auditMapper.toEntity(any(AuditDto.class))).thenReturn(audit);
        when(auditRepository.save(audit)).thenReturn(audit);
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        auditService.auditPhoneTransfer(phoneTransferDto);

        verify(objectMapper).writeValueAsString(phoneTransferDto);
        verify(auditMapper).toEntity(any(AuditDto.class));
        verify(auditRepository).save(audit);
        verify(auditMapper).toDto(audit);
        verify(transferProducer).sendAuditHistory(auditDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditPhoneTransfer_jsonProcessingException() throws JsonProcessingException {
        when(objectMapper.writeValueAsString(phoneTransferDto)).thenThrow(new JsonProcessingException("Serialization error") {
        });
        when(auditMapper.toEntity(any(AuditDto.class))).thenReturn(audit);
        when(auditRepository.save(audit)).thenReturn(audit);
        when(auditMapper.toDto(audit)).thenReturn(auditDto);

        auditService.auditPhoneTransfer(phoneTransferDto);

        verify(objectMapper).writeValueAsString(phoneTransferDto);
        verify(auditMapper).toEntity(any(AuditDto.class));
        verify(auditRepository).save(audit);
        verify(auditMapper).toDto(audit);
        verify(transferProducer).sendAuditHistory(auditDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }
}