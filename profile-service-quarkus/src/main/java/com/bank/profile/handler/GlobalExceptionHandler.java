package com.bank.profile.handler;

import com.bank.profile.dto.ErrorDto;
import com.bank.profile.exception.EntityNotUniqueException;
import com.bank.profile.kafka.producer.ErrorProducer;
import jakarta.inject.Inject;
import jakarta.persistence.EntityExistsException;
import jakarta.persistence.EntityNotFoundException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import org.jboss.logging.Logger;

/**
 * Глобальный обработчик исключений для JAX-RS ресурсов.
 /
 * В Spring это был @ControllerAdvice + ResponseEntityExceptionHandler.
 * В Quarkus — набор @Provider классов, реализующих ExceptionMapper<T>.
 /
 * Ключевое отличие от Spring-варианта: здесь доступен @Inject (CDI),
 * поэтому ErrorProducer инжектируется напрямую без @RequiredArgsConstructor.
 */
public class GlobalExceptionHandler {

    private static final Logger log = Logger.getLogger(GlobalExceptionHandler.class);

    // ── EntityNotFoundException → 404 ────────────────────────────────────────

    @Provider
    public static class NotFoundMapper implements ExceptionMapper<EntityNotFoundException> {

        @Inject
        ErrorProducer errorProducer;

        @Override
        public Response toResponse(EntityNotFoundException ex) {
            log.warnf("Entity not found: %s", ex.getMessage());
            errorProducer.sendError(ErrorDto.of(ex.getMessage()));
            return Response.status(Response.Status.NOT_FOUND)
                    .type(MediaType.APPLICATION_JSON)
                    .entity(ErrorDto.of(ex.getMessage()))
                    .build();
        }
    }

    // ── EntityNotUniqueException → 409 Conflict ───────────────────────────────

    @Provider
    public static class NotUniqueMapper implements ExceptionMapper<EntityNotUniqueException> {

        @Inject
        ErrorProducer errorProducer;

        @Override
        public Response toResponse(EntityNotUniqueException ex) {
            String message = ex.className + " with the same " + ex.fieldName + " already exists";
            log.warnf("Entity not unique: %s", message);
            errorProducer.sendError(ErrorDto.of(message));
            return Response.status(Response.Status.CONFLICT)
                    .type(MediaType.APPLICATION_JSON)
                    .entity(ErrorDto.of(message))
                    .build();
        }
    }

    // ── EntityExistsException → 409 Conflict ─────────────────────────────────

    @Provider
    public static class ExistsMapper implements ExceptionMapper<EntityExistsException> {

        @Inject
        ErrorProducer errorProducer;

        @Override
        public Response toResponse(EntityExistsException ex) {
            log.warnf("Entity already exists: %s", ex.getMessage());
            errorProducer.sendError(ErrorDto.of(ex.getMessage()));
            return Response.status(Response.Status.CONFLICT)
                    .type(MediaType.APPLICATION_JSON)
                    .entity(ErrorDto.of(ex.getMessage()))
                    .build();
        }
    }

    // ── Generic fallback → 500 ────────────────────────────────────────────────

    @Provider
    public static class GenericMapper implements ExceptionMapper<Exception> {

        @Inject
        ErrorProducer errorProducer;

        @Override
        public Response toResponse(Exception ex) {
            log.errorf(ex, "Unexpected error: %s", ex.getMessage());
            errorProducer.sendError(ErrorDto.of("Internal server error: " + ex.getMessage()));
            return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                    .type(MediaType.APPLICATION_JSON)
                    .entity(ErrorDto.of(ex.getMessage()))
                    .build();
        }
    }
}
