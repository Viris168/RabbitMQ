package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, Long> {
    boolean existsByConsumerNameAndEventId(String consumerName, String eventId);
}
