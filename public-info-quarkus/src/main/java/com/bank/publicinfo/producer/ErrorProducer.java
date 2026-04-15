package com.bank.publicinfo.producer;

import com.bank.publicinfo.dto.ErrorResponseDto;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.reactive.messaging.annotations.Merge;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.jboss.logging.Logger;

/**
 * Продюсер ошибок в Kafka.
 * Аналог Spring: KafkaTemplate<String, ErrorResponseDto>.send(topic, dto).
 * В Quarkus: Emitter<String> с каналом "error-out" (настроен в application.properties).
 */
@ApplicationScoped
public class ErrorProducer {

    private static final Logger LOG = Logger.getLogger(ErrorProducer.class);

    @Inject
    @Channel("error-out")
    Emitter<String> emitter;

    @Inject
    ObjectMapper objectMapper;

    public void sendErrorLog(ErrorResponseDto errorResponseDto) {
        try {
            String payload = objectMapper.writeValueAsString(errorResponseDto);
            emitter.send(payload);
            LOG.infof("Error response sent: code=%s", errorResponseDto.getErrorCode());
        } catch (Exception e) {
            LOG.errorf(e, "Failed to send error log: %s", e.getMessage());
        }
    }
}
