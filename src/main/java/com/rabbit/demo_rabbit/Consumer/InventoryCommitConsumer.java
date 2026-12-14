package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.publisher.OrderEventProducer;
import com.rabbit.demo_rabbit.service.EventDeduplicationService;
import com.rabbit.demo_rabbit.service.EventMessageParser;
import com.rabbit.demo_rabbit.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryCommitConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryCommitConsumer.class);

    @Value("${rabbitmq.routing.stock-expired}")
    private String stockExpiredKey;

    private final InventoryService inventoryService;
    private final OrderEventProducer orderEventProducer;
    private final EventMessageParser messageParser;
    private final EventDeduplicationService deduplicationService;

    public InventoryCommitConsumer(
            InventoryService inventoryService,
            OrderEventProducer orderEventProducer,
            EventMessageParser messageParser,
            EventDeduplicationService deduplicationService) {
        this.inventoryService = inventoryService;
        this.orderEventProducer = orderEventProducer;
        this.messageParser = messageParser;
        this.deduplicationService = deduplicationService;
    }

    @Transactional
    @RabbitListener(queues = {"${rabbitmq.queue.inventory-commit}"})
    public void onMessage(Message message) {
        Object parsed = messageParser.parse(message);
        if (parsed instanceof PaymentResultEvent paymentResultEvent) {
            handlePaymentResult(paymentResultEvent);
        } else if (parsed instanceof StockEvent stockEvent) {
            handleStockEvent(stockEvent);
        } else {
            throw new MessageConversionException("Unsupported message type in inventory_commit_queue: "
                    + parsed.getClass().getSimpleName());
        }
    }

    @Transactional
    public void handlePaymentResult(PaymentResultEvent event) {
        if (!deduplicationService.tryClaim("InventoryCommitConsumer", event.getEventId())) {
            LOGGER.info("Skipping duplicate PaymentResultEvent eventId={}", event.getEventId());
            return;
        }
        LOGGER.info("InventoryCommitConsumer received PaymentResultEvent -> {}", event);
        if (event.isSucceeded()) {
            inventoryService.commitReservation(event.getOrderId());
        } else {
            inventoryService.releaseReservation(event.getOrderId(), false)
                    .ifPresent(orderEventProducer::sendStockEvent);
        }
    }

    @Transactional
    public void handleStockEvent(StockEvent event) {
        if (!deduplicationService.tryClaim("InventoryCommitConsumer", event.getEventId())) {
            LOGGER.info("Skipping duplicate StockEvent eventId={}", event.getEventId());
            return;
        }
        LOGGER.info("InventoryCommitConsumer received StockEvent -> {}", event);
        if (stockExpiredKey.equals(event.getEventType())) {
            inventoryService.releaseReservation(event.getOrderId(), true);
        }
    }
}
