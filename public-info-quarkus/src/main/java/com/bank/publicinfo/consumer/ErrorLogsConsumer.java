package com.bank.publicinfo.consumer;

import io.smallrye.common.annotation.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.jboss.logging.Logger;

/**
 * Консьюмер топика error-logs.
 * Аналог Spring ErrorLogsConsumer — просто логирует входящие ошибки.
 */
@ApplicationScoped
public class ErrorLogsConsumer {

    private static final Logger LOG = Logger.getLogger(ErrorLogsConsumer.class);

    @Incoming("error-logs") @Blocking
    public void handleErrorLog(String message) {
        LOG.warnf("Error log received: %s", message);
    }
}
