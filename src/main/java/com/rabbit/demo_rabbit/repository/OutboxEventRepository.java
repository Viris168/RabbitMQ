package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.OutboxEvent;
import com.rabbit.demo_rabbit.entity.OutboxStatus;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findTop50ByStatusOrderByIdAsc(OutboxStatus status);
}
