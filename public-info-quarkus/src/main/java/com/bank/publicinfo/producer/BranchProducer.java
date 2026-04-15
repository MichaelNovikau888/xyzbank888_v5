package com.bank.publicinfo.producer;

import com.bank.publicinfo.dto.BranchDto;
import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.logging.Logger;

/** Продюсер Branch-событий. Аналог Spring KafkaTemplate<String, BranchDto>. */
@ApplicationScoped
public class BranchProducer {

    private static final Logger LOG = Logger.getLogger(BranchProducer.class);

    public void send(String topic, BranchDto dto) {
        LOG.infof("Branch event prepared for topic %s: id=%d", topic, dto.getId());
    }
}
