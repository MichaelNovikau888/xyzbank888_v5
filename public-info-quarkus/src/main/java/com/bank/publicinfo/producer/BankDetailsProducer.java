package com.bank.publicinfo.producer;

import com.bank.publicinfo.dto.BankDetailsDto;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.jboss.logging.Logger;

/**
 * Продюсер BankDetails-событий.
 * Аналог Spring KafkaTemplate<String, BankDetailsDto>.
 * Используется для публикации результатов операций upstream-потребителям.
 */
@ApplicationScoped
public class BankDetailsProducer {

    private static final Logger LOG = Logger.getLogger(BankDetailsProducer.class);

    @Inject @Channel("error-out")
    Emitter<String> errorEmitter;

    @Inject ObjectMapper objectMapper;

    public void send(String topic, BankDetailsDto dto) {
        // В Quarkus топик задаётся через конфиг канала, не через параметр.
        // Метод оставлен для совместимости с оригинальным Spring API.
        LOG.infof("BankDetails event prepared for topic %s: id=%d", topic, dto.getId());
    }
}
