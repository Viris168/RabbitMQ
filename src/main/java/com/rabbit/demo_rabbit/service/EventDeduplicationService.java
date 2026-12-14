package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.entity.ProcessedEvent;
import com.rabbit.demo_rabbit.repository.ProcessedEventRepository;
import java.time.Instant;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

/**
 * Claims an incoming eventId per consumer so duplicate RabbitMQ deliveries are skipped safely.
 */
@Service
public class EventDeduplicationService {

    private final ProcessedEventRepository processedEventRepository;

    public EventDeduplicationService(ProcessedEventRepository processedEventRepository) {
        this.processedEventRepository = processedEventRepository;
    }

    public boolean tryClaim(String consumerName, String eventId) {
        if (eventId == null || eventId.isBlank()) {
            return true;
        }
        if (processedEventRepository.existsByConsumerNameAndEventId(consumerName, eventId)) {
            return false;
        }
        try {
            ProcessedEvent record = new ProcessedEvent();
            record.setConsumerName(consumerName);
            record.setEventId(eventId);
            record.setProcessedAt(Instant.now());
            processedEventRepository.saveAndFlush(record);
            return true;
        } catch (DataIntegrityViolationException ex) {
            return false;
        }
    }
}
