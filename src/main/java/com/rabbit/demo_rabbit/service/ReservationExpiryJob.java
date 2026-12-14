package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.publisher.OrderEventProducer;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ReservationExpiryJob {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReservationExpiryJob.class);

    private final InventoryService inventoryService;
    private final OrderEventProducer orderEventProducer;

    public ReservationExpiryJob(
            InventoryService inventoryService,
            OrderEventProducer orderEventProducer) {
        this.inventoryService = inventoryService;
        this.orderEventProducer = orderEventProducer;
    }

    @Scheduled(fixedDelayString = "${app.reservation.expiry-check-ms:10000}")
    public void expireTimedOutReservations() {
        List<StockEvent> expiredEvents = inventoryService.claimExpiredReservations(Instant.now());
        for (StockEvent event : expiredEvents) {
            LOGGER.info("Publishing expired stock reservation event for orderId={}", event.getOrderId());
            orderEventProducer.sendStockEvent(event);
        }
    }
}
