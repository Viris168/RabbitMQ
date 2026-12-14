package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.OrderConfirmedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.service.OutboxService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitHandler;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RabbitListener(queues = {"${rabbitmq.queue.order-status}"})
public class OrderStatusConsumer {

    private static final int POINTS_PER_CONFIRMED_ORDER = 10;
    private static final Logger LOGGER = LoggerFactory.getLogger(OrderStatusConsumer.class);

    @Value("${rabbitmq.exchange.order}")
    private String orderExchange;

    @Value("${rabbitmq.routing.order-confirmed}")
    private String orderConfirmedRoutingKey;

    @Value("${rabbitmq.routing.stock-reserved}")
    private String stockReservedKey;

    @Value("${rabbitmq.routing.stock-failed}")
    private String stockFailedKey;

    @Value("${rabbitmq.routing.stock-expired}")
    private String stockExpiredKey;

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    public OrderStatusConsumer(OrderRepository orderRepository, OutboxService outboxService) {
        this.orderRepository = orderRepository;
        this.outboxService = outboxService;
    }

    @Transactional
    @RabbitHandler
    public void handleStockEvent(StockEvent event) {
        LOGGER.info("OrderStatusConsumer received StockEvent -> {}", event);

        OrderEntity order = orderRepository.findById(event.getOrderId()).orElse(null);
        if (order == null) {
            LOGGER.warn("Order not found for orderId={}", event.getOrderId());
            return;
        }

        if (stockReservedKey.equals(event.getEventType()) && order.getStatus() == OrderStatus.PENDING) {
            order.setStatus(OrderStatus.AWAITING_PAYMENT);
            orderRepository.save(order);
            LOGGER.info("Updated orderId={} status to AWAITING_PAYMENT", order.getId());
        } else if (stockFailedKey.equals(event.getEventType()) && order.getStatus() == OrderStatus.PENDING) {
            order.setStatus(OrderStatus.OUT_OF_STOCK);
            orderRepository.save(order);
            LOGGER.info("Updated orderId={} status to OUT_OF_STOCK", order.getId());
        } else if (stockExpiredKey.equals(event.getEventType())
                && (order.getStatus() == OrderStatus.AWAITING_PAYMENT || order.getStatus() == OrderStatus.PENDING)) {
            order.setStatus(OrderStatus.CANCELLED);
            orderRepository.save(order);
            LOGGER.info("Updated orderId={} status to CANCELLED (reservation expired)", order.getId());
        } else {
            LOGGER.debug("Ignoring StockEvent [{}] for orderId={} in status {}",
                    event.getEventType(), order.getId(), order.getStatus());
        }
    }

    @Transactional
    @RabbitHandler
    public void handlePaymentResult(PaymentResultEvent event) {
        LOGGER.info("OrderStatusConsumer received PaymentResultEvent -> {}", event);

        OrderEntity order = orderRepository.findById(event.getOrderId()).orElse(null);
        if (order == null) {
            LOGGER.warn("Order not found for orderId={}", event.getOrderId());
            return;
        }

        if (event.isSucceeded()) {
            if (order.getStatus() == OrderStatus.CONFIRMED) {
                return;
            }
            order.setStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);

            outboxService.enqueue(
                    orderExchange,
                    orderConfirmedRoutingKey,
                    new OrderConfirmedEvent(
                            order.getId(),
                            order.getUser().getId(),
                            POINTS_PER_CONFIRMED_ORDER));

            LOGGER.info("Updated orderId={} status to CONFIRMED and wrote outbox order.confirmed", order.getId());
        } else {
            order.setStatus(OrderStatus.PAYMENT_FAILED);
            orderRepository.save(order);
            LOGGER.info("Updated orderId={} status to PAYMENT_FAILED", order.getId());
        }
    }
}
