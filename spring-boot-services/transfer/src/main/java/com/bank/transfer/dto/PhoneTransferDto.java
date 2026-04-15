package com.bank.transfer.dto;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
public class PhoneTransferDto {
    private Long id;
    private String phoneNumber;
    private BigDecimal amount;
    private String purpose;
    private Long accountDetailsId;
    /** Идентификатор клиента. Пробрасывается в entity и notification-события. */
    private String clientId;
}
