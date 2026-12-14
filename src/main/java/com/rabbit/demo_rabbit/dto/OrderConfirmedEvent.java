package com.rabbit.demo_rabbit.dto;

import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderConfirmedEvent {
    private String eventId = UUID.randomUUID().toString();
    private Long orderId;
    private Long userId;
    private Integer pointsToAward;

    public OrderConfirmedEvent(Long orderId, Long userId, Integer pointsToAward) {
        this.eventId = UUID.randomUUID().toString();
        this.orderId = orderId;
        this.userId = userId;
        this.pointsToAward = pointsToAward;
    }
}
