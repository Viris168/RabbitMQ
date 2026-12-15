package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.OrderCreatedEvent;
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
public class InventoryConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryConsumer.class);

    @Value("${app.debug.inventory-delay-ms:0}")
    private long simulatedDelayMs;

    private final InventoryService inventoryService;
    private final OrderEventProducer orderEventProducer;
    private final EventMessageParser messageParser;
    private final EventDeduplicationService deduplicationService;

    public InventoryConsumer(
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
    @RabbitListener(queues = {"${rabbitmq.queue.inventory}"})
    public void onMessage(Message message) {
        Object parsed = messageParser.parse(message);
        if (!(parsed instanceof OrderCreatedEvent event)) {
            throw new MessageConversionException("Expected OrderCreatedEvent, got " + parsed.getClass().getSimpleName());
        }
        handleOrderCreated(event);
    }

    @Transactional
    public void handleOrderCreated(OrderCreatedEvent event) {
        if (!deduplicationService.tryClaim("InventoryConsumer", event.getEventId())) {
            LOGGER.info("Skipping duplicate OrderCreatedEvent eventId={}", event.getEventId());
            return;
        }
        LOGGER.info("InventoryConsumer received OrderCreatedEvent -> {}", event);
        if (simulatedDelayMs > 0) {
            try {
                Thread.sleep(simulatedDelayMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted during simulated inventory consumer delay", ex);
            }
        }
        StockEvent result = inventoryService.reserveStock(event);
        orderEventProducer.sendStockEvent(result);
    }
}
