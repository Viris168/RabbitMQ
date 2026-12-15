package com.rabbit.demo_rabbit.dto;

import java.util.List;

public record DlqReplayResponse(
        String dlqName,
        String targetExchange,
        String targetRoutingKey,
        int replayedCount,
        long remainingCount,
        List<String> replayedMessageIds
) {
}
