package com.rabbit.demo_rabbit.dto;

import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedEvent {
    private String eventId = UUID.randomUUID().toString();
    private Long orderId;
    private Long userId;
    private Long productId;
    private Integer quantity;

    public OrderCreatedEvent(Long orderId, Long userId, Long productId, Integer quantity) {
        this.eventId = UUID.randomUUID().toString();
        this.orderId = orderId;
        this.userId = userId;
        this.productId = productId;
        this.quantity = quantity;
    }
}
