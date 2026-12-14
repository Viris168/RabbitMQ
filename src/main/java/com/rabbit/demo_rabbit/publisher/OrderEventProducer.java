package com.rabbit.demo_rabbit.publisher;

import com.rabbit.demo_rabbit.dto.OrderPaidEvent;
import com.rabbit.demo_rabbit.dto.StockResultEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class OrderEventProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderEventProducer.class);

    @Value("${rabbitmq.exchange.name}")
    private String exchange;

    @Value("${rabbitmq.routing.order-paid}")
    private String orderPaidRoutingKey;

    @Value("${rabbitmq.routing.stock-reserved}")
    private String stockReservedRoutingKey;

    @Value("${rabbitmq.routing.stock-failed}")
    private String stockFailedRoutingKey;

    private final RabbitTemplate rabbitTemplate;

    public OrderEventProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void sendOrderPaid(OrderPaidEvent event) {
        LOGGER.info("Publishing OrderPaidEvent to exchange [{}] with routingKey [{}]: {}",
                exchange, orderPaidRoutingKey, event);
        rabbitTemplate.convertAndSend(exchange, orderPaidRoutingKey, event);
    }

    public void sendStockResult(StockResultEvent event) {
        String routingKey = event.isReserved() ? stockReservedRoutingKey : stockFailedRoutingKey;
        LOGGER.info("Publishing StockResultEvent to exchange [{}] with routingKey [{}]: {}",
                exchange, routingKey, event);
        rabbitTemplate.convertAndSend(exchange, routingKey, event);
    }
}
