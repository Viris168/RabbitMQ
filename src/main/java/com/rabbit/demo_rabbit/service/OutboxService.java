package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.entity.OutboxEvent;
import com.rabbit.demo_rabbit.entity.OutboxStatus;
import com.rabbit.demo_rabbit.repository.OutboxEventRepository;
import java.time.Instant;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

@Service
public class OutboxService {

    private final OutboxEventRepository outboxEventRepository;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    public OutboxService(OutboxEventRepository outboxEventRepository) {
        this.outboxEventRepository = outboxEventRepository;
    }

    public OutboxEvent enqueue(String exchangeName, String routingKey, Object event) {
        OutboxEvent outbox = new OutboxEvent();
        outbox.setExchangeName(exchangeName);
        outbox.setRoutingKey(routingKey);
        outbox.setEventType(event.getClass().getName());
        outbox.setPayload(jsonMapper.writeValueAsString(event));
        outbox.setStatus(OutboxStatus.PENDING);
        outbox.setCreatedAt(Instant.now());
        return outboxEventRepository.save(outbox);
    }
}
