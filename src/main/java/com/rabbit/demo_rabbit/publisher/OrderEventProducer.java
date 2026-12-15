package com.rabbit.demo_rabbit.publisher;

import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class OrderEventProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderEventProducer.class);

    @Value("${rabbitmq.exchange.inventory}")
    private String inventoryExchange;

    @Value("${rabbitmq.exchange.payment}")
    private String paymentExchange;

    @Value("${rabbitmq.routing.payment-succeeded}")
    private String paymentSucceededRoutingKey;

    @Value("${rabbitmq.routing.payment-failed}")
    private String paymentFailedRoutingKey;

    private final ReliableRabbitPublisher reliableRabbitPublisher;

    public OrderEventProducer(ReliableRabbitPublisher reliableRabbitPublisher) {
        this.reliableRabbitPublisher = reliableRabbitPublisher;
    }

    public void sendStockEvent(StockEvent event) {
        LOGGER.info("Publishing StockEvent to [{}] routingKey [{}]: {}",
                inventoryExchange, event.getEventType(), event);
        reliableRabbitPublisher.convertAndSendAndConfirm(inventoryExchange, event.getEventType(), event);
    }

    public void sendPaymentResult(PaymentResultEvent event) {
        String routingKey = event.isSucceeded() ? paymentSucceededRoutingKey : paymentFailedRoutingKey;
        LOGGER.info("Publishing PaymentResultEvent to [{}] routingKey [{}]: {}",
                paymentExchange, routingKey, event);
        reliableRabbitPublisher.convertAndSendAndConfirm(paymentExchange, routingKey, event);
    }
}
