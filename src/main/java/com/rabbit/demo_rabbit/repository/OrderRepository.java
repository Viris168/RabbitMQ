package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.OrderEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<OrderEntity, Long> {
}
