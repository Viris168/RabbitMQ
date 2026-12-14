package com.rabbit.demo_rabbit.dto;

import java.math.BigDecimal;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PaymentRequestedEvent {
    private String eventId = UUID.randomUUID().toString();
    private Long orderId;
    private Long userId;
    private BigDecimal amount;
    private boolean simulateFailure;
    private String cardToken;

    public PaymentRequestedEvent(Long orderId, Long userId, BigDecimal amount, boolean simulateFailure) {
        this.eventId = UUID.randomUUID().toString();
        this.orderId = orderId;
        this.userId = userId;
        this.amount = amount;
        this.simulateFailure = simulateFailure;
    }

    public PaymentRequestedEvent(Long orderId, Long userId, BigDecimal amount, boolean simulateFailure, String cardToken) {
        this.eventId = UUID.randomUUID().toString();
        this.orderId = orderId;
        this.userId = userId;
        this.amount = amount;
        this.simulateFailure = simulateFailure;
        this.cardToken = cardToken;
    }
}
