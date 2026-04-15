package com.bank.profile.kafka.producer;

import com.bank.profile.dto.ErrorDto;
import com.bank.profile.util.KafkaTopic;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.jboss.logging.Logger;

@ApplicationScoped
public class ErrorProducer {

    private static final Logger log = Logger.getLogger(ErrorProducer.class);

    @Inject
    @Channel("error-out")
    Emitter<ErrorDto> errorEmitter;

    @Inject
    KafkaTopic topicsConfig;

    public void sendError(ErrorDto dto) {
        log.warnf("Sending error event: %s", dto.getMessage());
        errorEmitter.send(
                Message.of(dto).addMetadata(
                        OutgoingKafkaRecordMetadata.<String>builder()
                                .withTopic(topicsConfig.getTopicError())
                                .build()
                )
        );
    }
}
