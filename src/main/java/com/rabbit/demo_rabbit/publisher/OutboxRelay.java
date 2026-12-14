package com.rabbit.demo_rabbit.publisher;

import com.rabbit.demo_rabbit.entity.OutboxEvent;
import com.rabbit.demo_rabbit.entity.OutboxStatus;
import com.rabbit.demo_rabbit.repository.OutboxEventRepository;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OutboxRelay {

    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate rabbitTemplate;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    public OutboxRelay(OutboxEventRepository outboxEventRepository, RabbitTemplate rabbitTemplate) {
        this.outboxEventRepository = outboxEventRepository;
        this.rabbitTemplate = rabbitTemplate;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:200}")
    public void publishPendingEvents() {
        List<OutboxEvent> pending = outboxEventRepository.findTop50ByStatusOrderByIdAsc(OutboxStatus.PENDING);
        for (OutboxEvent event : pending) {
            try {
                Class<?> eventClass = Class.forName(event.getEventType());
                Object payload = jsonMapper.readValue(event.getPayload(), eventClass);
                rabbitTemplate.convertAndSend(event.getExchangeName(), event.getRoutingKey(), payload);
                event.setStatus(OutboxStatus.PUBLISHED);
                event.setPublishedAt(Instant.now());
                outboxEventRepository.save(event);
                LOGGER.info("OutboxRelay published [{}] to [{}] routingKey [{}]",
                        event.getEventType(), event.getExchangeName(), event.getRoutingKey());
            } catch (Exception ex) {
                LOGGER.error("Failed to publish outbox event id={}", event.getId(), ex);
                break;
            }
        }
    }
}
