package com.bank.transfer.aspect;

import com.bank.transfer.dto.AccountTransferDto;
import com.bank.transfer.dto.CardTransferDto;
import com.bank.transfer.dto.PhoneTransferDto;
import com.bank.transfer.kafka.TransferProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Before;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.function.Consumer;

@Aspect
@Component
@Slf4j
@RequiredArgsConstructor
public class AuditAspect {
    private final TransferProducer transferProducer;

    @Before("execution(* com.bank.transfer.service.TransferServiceImpl.saveAccountTransfer(..)) && args(dto)")
    public void processAccountTransfer(AccountTransferDto dto) {
        processTransferAccount(
                dto,
                d -> transferProducer.sendAccountTransfer((AccountTransferDto) d),
                "account",
                dto.getAccountNumber(),
                dto.getAmount()
        );
    }

    @Before("execution(* com.bank.transfer.service.TransferServiceImpl.saveCardTransfer(..)) && args(dto)")
    public void processCardTransfer(CardTransferDto dto) {
        processTransfer(
                dto,
                d -> transferProducer.sendCardTransfer((CardTransferDto) d),
                "card",
                dto.getCardNumber(),
                dto.getAmount()
        );
    }

    @Before("execution(* com.bank.transfer.service.TransferServiceImpl.savePhoneTransfer(..)) && args(dto)")
    public void processPhoneTransfer(PhoneTransferDto dto) {
        processTransfer(
                dto,
                d -> transferProducer.sendPhoneTransfer((PhoneTransferDto) d),
                "phone",
                dto.getPhoneNumber(),
                dto.getAmount()
        );
    }

    private void processTransfer(Object dto, Consumer<Object> sendAction, String transferType,
                                 Long number, BigDecimal amount) {
        try {
            sendAction.accept(dto);
            log.info("{} transfer initiated: {}Number={}, amount={}", transferType, transferType, number, amount);
        } catch (Exception e) {
            log.error("Failed to initiate {} transfer: {}Number={}", transferType, transferType, number);
            throw new RuntimeException("Failed to process " + transferType + " transfer", e);
        }

    }

    private void processTransferAccount(Object dto, Consumer<Object> sendAction, String transferType,
                                        String number, BigDecimal amount) {
        try {
            sendAction.accept(dto);
            log.info("{} transfer initiated: {}Number={}, amount={}", transferType, transferType, number, amount);
        } catch (Exception e) {
            log.error("Failed to initiate {} transfer: {}Number={}", transferType, transferType, number);
            throw new RuntimeException("Failed to process " + transferType + " transfer", e);
        }
    }
}