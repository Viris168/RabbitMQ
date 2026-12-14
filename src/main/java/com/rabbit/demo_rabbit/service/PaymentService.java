package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.entity.PaymentRecord;
import com.rabbit.demo_rabbit.entity.PaymentStatus;
import com.rabbit.demo_rabbit.repository.PaymentRecordRepository;
import java.time.Instant;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private final PaymentRecordRepository paymentRecordRepository;
    private final PaymentGateway paymentGateway;

    public PaymentService(
            PaymentRecordRepository paymentRecordRepository,
            PaymentGateway paymentGateway) {
        this.paymentRecordRepository = paymentRecordRepository;
        this.paymentGateway = paymentGateway;
    }

    @Transactional
    public PaymentResultEvent processPayment(PaymentRequestedEvent event) {
        Optional<PaymentRecord> existing = paymentRecordRepository.findByOrderId(event.getOrderId());
        if (existing.isPresent()) {
            PaymentRecord record = existing.get();
            return new PaymentResultEvent(
                    record.getStatus() == PaymentStatus.SUCCEEDED,
                    record.getOrderId(),
                    event.getUserId(),
                    record.getAmount(),
                    record.getGatewayTransactionId(),
                    record.getStatus() == PaymentStatus.SUCCEEDED
                            ? "Idempotent replay"
                            : record.getFailureReason());
        }

        String idempotencyKey = "order-" + event.getOrderId();
        PaymentGateway.ChargeResult charge = paymentGateway.charge(
                idempotencyKey,
                event.getAmount(),
                event.isSimulateFailure(),
                event.getCardToken());

        PaymentRecord record = new PaymentRecord();
        record.setOrderId(event.getOrderId());
        record.setIdempotencyKey(idempotencyKey);
        record.setAmount(event.getAmount());
        record.setStatus(charge.succeeded() ? PaymentStatus.SUCCEEDED : PaymentStatus.FAILED);
        record.setGatewayTransactionId(charge.transactionId());
        record.setFailureReason(charge.succeeded() ? null : charge.message());
        record.setCreatedAt(Instant.now());
        paymentRecordRepository.save(record);

        return new PaymentResultEvent(
                charge.succeeded(),
                event.getOrderId(),
                event.getUserId(),
                event.getAmount(),
                charge.transactionId(),
                charge.message());
    }
}
