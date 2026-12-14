package com.rabbit.demo_rabbit.dto;

import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class StockEvent {
    private String eventId = UUID.randomUUID().toString();
    private String eventType;
    private Long orderId;
    private Long reservationId;
    private Long productId;
    private Integer quantity;
    private String reason;

    public StockEvent(
            String eventType,
            Long orderId,
            Long reservationId,
            Long productId,
            Integer quantity,
            String reason) {
        this.eventId = UUID.randomUUID().toString();
        this.eventType = eventType;
        this.orderId = orderId;
        this.reservationId = reservationId;
        this.productId = productId;
        this.quantity = quantity;
        this.reason = reason;
    }
}
