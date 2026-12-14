package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.OrderCreatedEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.publisher.OrderEventProducer;
import com.rabbit.demo_rabbit.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryConsumer.class);

    private final InventoryService inventoryService;
    private final OrderEventProducer orderEventProducer;

    public InventoryConsumer(InventoryService inventoryService, OrderEventProducer orderEventProducer) {
        this.inventoryService = inventoryService;
        this.orderEventProducer = orderEventProducer;
    }

    @RabbitListener(queues = {"${rabbitmq.queue.inventory}"})
    public void handleOrderCreated(OrderCreatedEvent event) {
        LOGGER.info("InventoryConsumer received OrderCreatedEvent -> {}", event);
        StockEvent result = inventoryService.reserveStock(event);
        orderEventProducer.sendStockEvent(result);
    }
}
