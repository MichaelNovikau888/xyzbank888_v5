package com.bank.publicinfo.producer;

import com.bank.publicinfo.dto.LicenseDto;
import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.logging.Logger;

/** Продюсер License-событий. */
@ApplicationScoped
public class LicenseProducer {

    private static final Logger LOG = Logger.getLogger(LicenseProducer.class);

    public void send(String topic, LicenseDto dto) {
        LOG.infof("License event prepared for topic %s: id=%d", topic, dto.getId());
    }
}
