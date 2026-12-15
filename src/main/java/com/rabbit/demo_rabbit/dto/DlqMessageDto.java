package com.rabbit.demo_rabbit.dto;

import java.util.Map;

public record DlqMessageDto(
        String dlqName,
        String sourceQueue,
        long deliveryTag,
        boolean redelivered,
        String messageId,
        String contentType,
        String exchange,
        String routingKey,
        Integer replayCount,
        String firstDeathQueue,
        String firstDeathExchange,
        String firstDeathReason,
        Map<String, Object> headers,
        String payload
) {
}
