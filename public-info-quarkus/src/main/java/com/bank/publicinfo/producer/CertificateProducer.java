package com.bank.publicinfo.producer;

import com.bank.publicinfo.dto.CertificateDto;
import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.logging.Logger;

/** Продюсер Certificate-событий. */
@ApplicationScoped
public class CertificateProducer {

    private static final Logger LOG = Logger.getLogger(CertificateProducer.class);

    public void send(String topic, CertificateDto dto) {
        LOG.infof("Certificate event prepared for topic %s: id=%d", topic, dto.getId());
    }
}
