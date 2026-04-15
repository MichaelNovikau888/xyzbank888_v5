package com.bank.publicinfo.producer;

import com.bank.publicinfo.dto.ATMDto;
import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.logging.Logger;

/** Продюсер ATM-событий. Аналог Spring KafkaTemplate<String, ATMDto>. */
@ApplicationScoped
public class ATMProducer {

    private static final Logger LOG = Logger.getLogger(ATMProducer.class);

    public void send(String topic, ATMDto dto) {
        LOG.infof("ATM event prepared for topic %s: id=%d", topic, dto.getId());
    }
}
