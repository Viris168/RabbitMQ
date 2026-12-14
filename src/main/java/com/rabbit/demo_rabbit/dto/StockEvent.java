package com.rabbit.demo_rabbit.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class StockEvent {
    private String eventType;
    private Long orderId;
    private Long reservationId;
    private Long productId;
    private Integer quantity;
    private String reason;
}
