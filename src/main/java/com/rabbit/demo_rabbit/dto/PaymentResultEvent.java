package com.rabbit.demo_rabbit.dto;

import java.math.BigDecimal;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PaymentResultEvent {
    private String eventId = UUID.randomUUID().toString();
    private boolean succeeded;
    private Long orderId;
    private Long userId;
    private BigDecimal amount;
    private String gatewayTransactionId;
    private String reason;

    public PaymentResultEvent(
            boolean succeeded,
            Long orderId,
            Long userId,
            BigDecimal amount,
            String gatewayTransactionId,
            String reason) {
        this.eventId = UUID.randomUUID().toString();
        this.succeeded = succeeded;
        this.orderId = orderId;
        this.userId = userId;
        this.amount = amount;
        this.gatewayTransactionId = gatewayTransactionId;
        this.reason = reason;
    }
}
