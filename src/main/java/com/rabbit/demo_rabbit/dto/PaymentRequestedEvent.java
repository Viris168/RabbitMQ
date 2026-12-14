package com.rabbit.demo_rabbit.dto;

import java.math.BigDecimal;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PaymentRequestedEvent {
    private Long orderId;
    private Long userId;
    private BigDecimal amount;
    private boolean simulateFailure;
}
