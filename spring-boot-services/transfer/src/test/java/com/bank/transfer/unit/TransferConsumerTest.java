package com.bank.transfer.unit;

import com.bank.transfer.dto.AccountTransferDto;
import com.bank.transfer.dto.CardTransferDto;
import com.bank.transfer.dto.PhoneTransferDto;
import com.bank.transfer.exception.KafkaErrorPublisher;
import com.bank.transfer.kafka.TransferConsumer;
import com.bank.transfer.service.TransferService;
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
class TransferConsumerTest {

    @Mock
    private TransferService transferService;

    @Mock
    private KafkaErrorPublisher errorPublisher;

    @InjectMocks
    private TransferConsumer transferConsumer;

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
    void listenAccountTransfer_success() {
        transferConsumer.listenAccountTransfer(accountTransferDto);
        verifyNoInteractions(transferService, errorPublisher);
        verifyNoMoreInteractions(transferService, errorPublisher);
    }

    @Test
    void listenAccountTransfer_nullAccountDetailsId_throwsException() {
        accountTransferDto.setAccountDetailsId(null);
        transferConsumer.listenAccountTransfer(accountTransferDto);
        verify(errorPublisher).publish(any(IllegalArgumentException.class), eq(null));
        verifyNoInteractions(transferService);
        verifyNoMoreInteractions(transferService);
    }

    @Test
    void listenCardTransfer_success() {
        transferConsumer.listenCardTransfer(cardTransferDto);
        verifyNoInteractions(transferService, errorPublisher);
        verifyNoMoreInteractions(transferService, errorPublisher);
    }

    @Test
    void listenCardTransfer_nullAccountDetailsId_throwsException() {
        cardTransferDto.setAccountDetailsId(null);
        transferConsumer.listenCardTransfer(cardTransferDto);
        verify(errorPublisher).publish(any(IllegalArgumentException.class), eq(null));
        verifyNoInteractions(transferService);
        verifyNoMoreInteractions(transferService);
    }

    @Test
    void listenPhoneTransfer_success() {
        transferConsumer.listenPhoneTransfer(phoneTransferDto);
        verifyNoInteractions(transferService, errorPublisher);
        verifyNoMoreInteractions(transferService, errorPublisher);
    }

    @Test
    void listenPhoneTransfer_nullAccountDetailsId_throwsException() {
        phoneTransferDto.setAccountDetailsId(null);
        transferConsumer.listenPhoneTransfer(phoneTransferDto);
        verify(errorPublisher).publish(any(IllegalArgumentException.class), eq(null));
        verifyNoInteractions(transferService);
        verifyNoMoreInteractions(transferService);
    }

    @Test
    void listenAccountDetailsGet_accountTransfer_success() {
        transferConsumer.listenAccountTransfer(accountTransferDto);
        transferConsumer.listenAccountDetailsGet(TestConstants.ACCOUNT_DETAILS_ID);
        verify(transferService).saveAccountTransfer(accountTransferDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void listenAccountDetailsGet_cardTransfer_success() {
        transferConsumer.listenCardTransfer(cardTransferDto);
        transferConsumer.listenAccountDetailsGet(TestConstants.ACCOUNT_DETAILS_ID);
        verify(transferService).saveCardTransfer(cardTransferDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void listenAccountDetailsGet_phoneTransfer_success() {
        transferConsumer.listenPhoneTransfer(phoneTransferDto);
        transferConsumer.listenAccountDetailsGet(TestConstants.ACCOUNT_DETAILS_ID);
        verify(transferService).savePhoneTransfer(phoneTransferDto);
        verifyNoInteractions(errorPublisher);
        verifyNoMoreInteractions(errorPublisher);
    }

    @Test
    void listenAccountDetailsGet_nullAccountDetailsId_noAction() {
        transferConsumer.listenAccountDetailsGet(null);
        verifyNoInteractions(transferService, errorPublisher);
        verifyNoMoreInteractions(transferService, errorPublisher);
    }

    @Test
    void listenAccountDetailsGet_noPendingTransfer_noAction() {
        transferConsumer.listenAccountDetailsGet(TestConstants.ACCOUNT_DETAILS_ID);
        verifyNoInteractions(transferService, errorPublisher);
        verifyNoMoreInteractions(transferService, errorPublisher);
    }

    @Test
    void listenAccountDetailsGet_exceptionDuringProcessing() {
        transferConsumer.listenPhoneTransfer(phoneTransferDto);
        doThrow(new RuntimeException("Processing error")).when(transferService).savePhoneTransfer(phoneTransferDto);
        transferConsumer.listenAccountDetailsGet(TestConstants.ACCOUNT_DETAILS_ID);
        verify(transferService).savePhoneTransfer(phoneTransferDto);
        verify(errorPublisher).publish(any(RuntimeException.class), eq(null));
    }
}