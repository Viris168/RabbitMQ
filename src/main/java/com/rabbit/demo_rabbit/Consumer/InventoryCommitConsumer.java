package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.publisher.OrderEventProducer;
import com.rabbit.demo_rabbit.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitHandler;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
@RabbitListener(queues = {"${rabbitmq.queue.inventory-commit}"})
public class InventoryCommitConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryCommitConsumer.class);

    @Value("${rabbitmq.routing.stock-expired}")
    private String stockExpiredKey;

    private final InventoryService inventoryService;
    private final OrderEventProducer orderEventProducer;

    public InventoryCommitConsumer(
            InventoryService inventoryService,
            OrderEventProducer orderEventProducer) {
        this.inventoryService = inventoryService;
        this.orderEventProducer = orderEventProducer;
    }

    @RabbitHandler
    public void handlePaymentResult(PaymentResultEvent event) {
        LOGGER.info("InventoryCommitConsumer received PaymentResultEvent -> {}", event);
        if (event.isSucceeded()) {
            inventoryService.commitReservation(event.getOrderId());
        } else {
            inventoryService.releaseReservation(event.getOrderId(), false)
                    .ifPresent(orderEventProducer::sendStockEvent);
        }
    }

    @RabbitHandler
    public void handleStockEvent(StockEvent event) {
        LOGGER.info("InventoryCommitConsumer received StockEvent -> {}", event);
        if (stockExpiredKey.equals(event.getEventType())) {
            inventoryService.releaseReservation(event.getOrderId(), true);
        }
    }
}
