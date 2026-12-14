package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.ReservationStatus;
import com.rabbit.demo_rabbit.entity.StockReservation;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface StockReservationRepository extends JpaRepository<StockReservation, Long> {

    Optional<StockReservation> findByOrderId(Long orderId);

    List<StockReservation> findByStatusAndExpiryPublishedFalseAndExpiresAtBefore(
            ReservationStatus status,
            Instant cutoff);
}
