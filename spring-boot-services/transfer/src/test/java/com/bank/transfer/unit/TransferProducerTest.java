package com.bank.transfer.unit;

import com.bank.transfer.dto.AccountTransferDto;
import com.bank.transfer.dto.AuditDto;
import com.bank.transfer.dto.CardTransferDto;
import com.bank.transfer.dto.PhoneTransferDto;
import com.bank.transfer.kafka.TransferProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;


import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class TransferProducerTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @InjectMocks
    private TransferProducer transferProducer;

    private AccountTransferDto accountTransferDto;
    private CardTransferDto cardTransferDto;
    private PhoneTransferDto phoneTransferDto;
    private AuditDto auditDto;

    @BeforeEach
    void setUp() {
        accountTransferDto = createAccountTransferDto();
        cardTransferDto = createCardTransferDto();
        phoneTransferDto = createPhoneTransferDto();
        auditDto = createAuditDto();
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

    private AuditDto createAuditDto() {
        AuditDto dto = new AuditDto();
        dto.setId(TestConstants.ID);
        return dto;
    }

    @Test
    void sendAccountTransfer_success() {
        transferProducer.sendAccountTransfer(accountTransferDto);

        verify(kafkaTemplate).send("transfer.account", accountTransferDto);
    }

    @Test
    void sendCardTransfer_success() {
        transferProducer.sendCardTransfer(cardTransferDto);

        verify(kafkaTemplate).send("transfer.card", cardTransferDto);
    }

    @Test
    void sendPhoneTransfer_success() {
        transferProducer.sendPhoneTransfer(phoneTransferDto);

        verify(kafkaTemplate).send("transfer.phone", phoneTransferDto);
    }

    @Test
    void sendAuditHistory_success() {
        transferProducer.sendAuditHistory(auditDto);

        verify(kafkaTemplate).send("audit.history", "1", auditDto);
    }

    @Test
    void sendAccountTransferToSuspicious_success() {
        transferProducer.sendAccountTransferToSuspicious(accountTransferDto);

        verify(kafkaTemplate).send("suspicious-transfers.create", "1", accountTransferDto);
    }

    @Test
    void sendCardTransferToSuspicious_success() {
        transferProducer.sendCardTransferToSuspicious(cardTransferDto);

        verify(kafkaTemplate).send("suspicious-transfers.create", "1", cardTransferDto);
    }

    @Test
    void sendPhoneTransferToSuspicious_success() {
        transferProducer.sendPhoneTransferToSuspicious(phoneTransferDto);

        verify(kafkaTemplate).send("suspicious-transfers.create", "1", phoneTransferDto);
    }
}