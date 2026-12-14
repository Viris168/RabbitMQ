package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.StockResultEvent;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderStatusConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderStatusConsumer.class);

    private final OrderRepository orderRepository;

    public OrderStatusConsumer(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Transactional
    @RabbitListener(queues = {"${rabbitmq.queue.order-status}"})
    public void handleStockResult(StockResultEvent event) {
        LOGGER.info("OrderStatusConsumer received StockResultEvent -> {}", event);

        OrderEntity order = orderRepository.findById(event.getOrderId()).orElse(null);
        if (order == null) {
            LOGGER.warn("Order not found for orderId={}", event.getOrderId());
            return;
        }

        OrderStatus nextStatus = event.isReserved() ? OrderStatus.PAID : OrderStatus.OUT_OF_STOCK;
        order.setStatus(nextStatus);
        orderRepository.save(order);

        LOGGER.info("Updated orderId={} status to {}", order.getId(), nextStatus);
    }
}
