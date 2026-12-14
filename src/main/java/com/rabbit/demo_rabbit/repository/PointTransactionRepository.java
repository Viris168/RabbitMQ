package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.PointTransaction;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PointTransactionRepository extends JpaRepository<PointTransaction, Long> {
    boolean existsByOrderId(Long orderId);
}
