package com.rabbit.demo_rabbit.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class StockResultEvent {
    private Long orderId;
    private Long userId;
    private Long productId;
    private Integer quantity;
    private boolean reserved;
    private Integer pointsToAward;
    private String reason;
}
