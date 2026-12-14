package com.rabbit.demo_rabbit.dto;

import java.math.BigDecimal;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PaymentResultEvent {
    private boolean succeeded;
    private Long orderId;
    private Long userId;
    private BigDecimal amount;
    private String gatewayTransactionId;
    private String reason;
}
