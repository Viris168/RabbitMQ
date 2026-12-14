package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.OrderCreatedEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.entity.ReservationStatus;
import com.rabbit.demo_rabbit.entity.StockReservation;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.StockReservationRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    @Value("${rabbitmq.routing.stock-reserved}")
    private String stockReservedKey;

    @Value("${rabbitmq.routing.stock-failed}")
    private String stockFailedKey;

    @Value("${rabbitmq.routing.stock-released}")
    private String stockReleasedKey;

    @Value("${rabbitmq.routing.stock-expired}")
    private String stockExpiredKey;

    @Value("${app.reservation.expiry-minutes:15}")
    private long reservationExpiryMinutes;

    private final ProductRepository productRepository;
    private final StockReservationRepository stockReservationRepository;

    public InventoryService(
            ProductRepository productRepository,
            StockReservationRepository stockReservationRepository) {
        this.productRepository = productRepository;
        this.stockReservationRepository = stockReservationRepository;
    }

    @Transactional
    public StockEvent reserveStock(OrderCreatedEvent event) {
        Optional<StockReservation> existing = stockReservationRepository.findByOrderId(event.getOrderId());
        if (existing.isPresent()) {
            StockReservation res = existing.get();
            boolean active = res.getStatus() == ReservationStatus.RESERVED
                    || res.getStatus() == ReservationStatus.COMMITTED;
            return new StockEvent(
                    active ? stockReservedKey : stockFailedKey,
                    event.getOrderId(),
                    res.getId(),
                    res.getProductId(),
                    res.getQuantity(),
                    active ? "Already reserved" : "Reservation no longer active");
        }

        int quantity = event.getQuantity() == null ? 0 : event.getQuantity();
        if (quantity <= 0) {
            return new StockEvent(
                    stockFailedKey,
                    event.getOrderId(),
                    null,
                    event.getProductId(),
                    quantity,
                    "Invalid quantity");
        }

        int updated = productRepository.decrementStockIfAvailable(event.getProductId(), quantity);
        if (updated == 0) {
            return new StockEvent(
                    stockFailedKey,
                    event.getOrderId(),
                    null,
                    event.getProductId(),
                    quantity,
                    "Out of stock");
        }

        Instant now = Instant.now();
        StockReservation reservation = new StockReservation();
        reservation.setOrderId(event.getOrderId());
        reservation.setProductId(event.getProductId());
        reservation.setQuantity(quantity);
        reservation.setStatus(ReservationStatus.RESERVED);
        reservation.setExpiresAt(now.plus(Duration.ofMinutes(reservationExpiryMinutes)));
        reservation.setExpiryPublished(false);
        reservation.setCreatedAt(now);

        StockReservation saved = stockReservationRepository.save(reservation);
        return new StockEvent(
                stockReservedKey,
                saved.getOrderId(),
                saved.getId(),
                saved.getProductId(),
                saved.getQuantity(),
                "Stock reserved");
    }

    @Transactional
    public void commitReservation(Long orderId) {
        stockReservationRepository.findByOrderId(orderId).ifPresent(reservation -> {
            if (reservation.getStatus() == ReservationStatus.RESERVED) {
                reservation.setStatus(ReservationStatus.COMMITTED);
                stockReservationRepository.save(reservation);
            }
        });
    }

    @Transactional
    public Optional<StockEvent> releaseReservation(Long orderId, boolean expired) {
        Optional<StockReservation> optional = stockReservationRepository.findByOrderId(orderId);
        if (optional.isEmpty()) {
            return Optional.empty();
        }

        StockReservation reservation = optional.get();
        if (reservation.getStatus() != ReservationStatus.RESERVED) {
            return Optional.empty();
        }

        productRepository.incrementStock(reservation.getProductId(), reservation.getQuantity());
        reservation.setStatus(expired ? ReservationStatus.EXPIRED : ReservationStatus.RELEASED);
        stockReservationRepository.save(reservation);

        String eventType = expired ? stockExpiredKey : stockReleasedKey;
        String reason = expired ? "Reservation expired" : "Payment failed";
        return Optional.of(new StockEvent(
                eventType,
                reservation.getOrderId(),
                reservation.getId(),
                reservation.getProductId(),
                reservation.getQuantity(),
                reason));
    }

    @Transactional
    public List<StockEvent> claimExpiredReservations(Instant cutoff) {
        List<StockReservation> expired = stockReservationRepository
                .findByStatusAndExpiryPublishedFalseAndExpiresAtBefore(ReservationStatus.RESERVED, cutoff);
        return expired.stream()
                .map(res -> {
                    res.setExpiryPublished(true);
                    stockReservationRepository.save(res);
                    return new StockEvent(
                            stockExpiredKey,
                            res.getOrderId(),
                            res.getId(),
                            res.getProductId(),
                            res.getQuantity(),
                            "Reservation expired after " + reservationExpiryMinutes + " minute(s)");
                })
                .toList();
    }
}
