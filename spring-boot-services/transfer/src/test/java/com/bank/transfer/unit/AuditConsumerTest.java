package com.bank.transfer.unit;

import com.bank.transfer.dto.AccountTransferDto;
import com.bank.transfer.dto.CardTransferDto;
import com.bank.transfer.dto.PhoneTransferDto;
import com.bank.transfer.exception.KafkaErrorPublisher;
import com.bank.transfer.kafka.AuditConsumer;
import com.bank.transfer.service.AuditService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class AuditConsumerTest {

    @Mock
    private AuditService auditService;

    @Mock
    private KafkaErrorPublisher errorPublisher;

    @InjectMocks
    private AuditConsumer auditConsumer;

    private AccountTransferDto accountTransferDto;
    private CardTransferDto cardTransferDto;
    private PhoneTransferDto phoneTransferDto;

    @BeforeEach
    void setUp() {
        accountTransferDto = createAccountTransferDto();
        cardTransferDto = createCardTransferDto();
        phoneTransferDto = createPhoneTransferDto();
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
    void auditAccountTransfer_success() {
        auditConsumer.auditAccountTransfer(accountTransferDto);

        verify(auditService).auditAccountTransfer(accountTransferDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditAccountTransfer_exception() {
        doThrow(new RuntimeException("Audit error")).when(auditService).auditAccountTransfer(accountTransferDto);

        auditConsumer.auditAccountTransfer(accountTransferDto);

        verify(auditService).auditAccountTransfer(accountTransferDto);
        verify(errorPublisher).publish(any(RuntimeException.class), eq(null));
    }

    @Test
    void auditCardTransfer_success() {
        auditConsumer.auditCardTransfer(cardTransferDto);

        verify(auditService).auditCardTransfer(cardTransferDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditCardTransfer_exception() {
        doThrow(new RuntimeException("Audit error")).when(auditService).auditCardTransfer(cardTransferDto);

        auditConsumer.auditCardTransfer(cardTransferDto);

        verify(auditService).auditCardTransfer(cardTransferDto);
        verify(errorPublisher).publish(any(RuntimeException.class), eq(null));
    }

    @Test
    void auditPhoneTransfer_success() {
        auditConsumer.auditPhoneTransfer(phoneTransferDto);

        verify(auditService).auditPhoneTransfer(phoneTransferDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void auditPhoneTransfer_exception() {
        doThrow(new RuntimeException("Audit error")).when(auditService).auditPhoneTransfer(phoneTransferDto);

        auditConsumer.auditPhoneTransfer(phoneTransferDto);

        verify(auditService).auditPhoneTransfer(phoneTransferDto);
        verify(errorPublisher).publish(any(RuntimeException.class), eq(null));
    }
}