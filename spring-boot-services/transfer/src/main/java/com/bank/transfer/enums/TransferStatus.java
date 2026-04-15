package com.bank.transfer.enums;

/**
 * Жизненный цикл перевода с точки зрения уведомлений.
 *
 *  CREATED   — перевод сохранён в БД, ожидает антифрод-проверки
 *  COMPLETED — антифрод разрешил (ALLOW/REVIEW), перевод исполняется
 *  BLOCKED   — антифрод заблокировал (BLOCK)
 *  CANCELLED — отменён клиентом или системой (до исполнения)
 */
public enum TransferStatus {
    CREATED,
    COMPLETED,
    BLOCKED,
    CANCELLED
}
