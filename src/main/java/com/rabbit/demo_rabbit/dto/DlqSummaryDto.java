package com.rabbit.demo_rabbit.dto;

public record DlqSummaryDto(
        String dlqName,
        String sourceQueue,
        long messageCount,
        int consumerCount
) {
}
