package com.rabbit.demo_rabbit.service;

import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class PaymentGateway {

    public ChargeResult charge(String idempotencyKey, BigDecimal amount, boolean simulateFailure) {
        if (simulateFailure) {
            return new ChargeResult(false, null, "Simulated payment gateway failure");
        }
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            return new ChargeResult(false, null, "Invalid charge amount");
        }
        return new ChargeResult(true, "gw-" + UUID.randomUUID(), "Payment approved");
    }

    public record ChargeResult(boolean succeeded, String transactionId, String message) {
    }
}
