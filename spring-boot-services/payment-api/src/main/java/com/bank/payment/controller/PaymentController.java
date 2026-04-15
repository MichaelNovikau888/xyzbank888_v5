package com.bank.payment.controller;

import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.service.IdempotencyKeyGenerator;
import com.bank.payment.service.PaymentService;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final PaymentService paymentService;
    private final IdempotencyKeyGenerator keyGenerator;

    public PaymentController(PaymentService paymentService,
                             IdempotencyKeyGenerator keyGenerator) {
        this.paymentService = paymentService;
        this.keyGenerator   = keyGenerator;
    }

    /**
     * Создание платежа с поддержкой идемпотентности.
     *
     * <p>Idempotency-Key генерируется сервером на основе параметров платежа
     * и 3-секундного временного окна — клиент не передаёт его вручную.
     * Это исключает двойное списание при быстром повторном нажатии кнопки:
     * два одинаковых запроса в течение 3 секунд получат один и тот же ключ
     * и будут распознаны как дубль на уровне UNIQUE-ограничения в БД.
     */
    @PostMapping
    public ResponseEntity<PaymentResponse> createPayment(
            @RequestHeader("Client-Id") String clientId,
            @Valid @RequestBody CreatePaymentRequest request) {

        // Ключ генерирует сервер — клиент не может подменить его новым UUID.
        String idempotencyKey = keyGenerator.generateKey(
                clientId,
                request.getRecipientAccount(),
                request.getAmount(),
                request.getCurrency()
        );

        PaymentResponse response = paymentService.createPayment(
                clientId,
                idempotencyKey,
                request
        );

        return ResponseEntity.ok(response);
    }

    /**
     * Получение статуса платежа
     */
    @GetMapping("/{paymentId}")
    public ResponseEntity<PaymentResponse> getPaymentStatus(
            @PathVariable Long paymentId,
            @RequestHeader("Client-Id") String clientId) {
        
        PaymentResponse response = paymentService.getPaymentStatus(clientId, paymentId);
        return ResponseEntity.ok(response);
    }

    /**
     * Получение платежа по идемпотентному ключу
     */
    @GetMapping("/by-key/{idempotencyKey}")
    public ResponseEntity<PaymentResponse> getPaymentByKey(
            @PathVariable String idempotencyKey,
            @RequestHeader("Client-Id") String clientId) {
        
        PaymentResponse response = paymentService.getPaymentByKey(clientId, idempotencyKey);
        return ResponseEntity.ok(response);
    }
}