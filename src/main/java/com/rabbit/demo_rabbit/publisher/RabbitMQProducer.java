package com.rabbit.demo_rabbit.publisher;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class RabbitMQProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMQProducer.class);

    @Value("${rabbitmq.exchange.order}")
    private String exchange;

    @Value("${rabbitmq.routing.string}")
    private String routingKey;

    private final ReliableRabbitPublisher reliableRabbitPublisher;

    public RabbitMQProducer(ReliableRabbitPublisher reliableRabbitPublisher) {
        this.reliableRabbitPublisher = reliableRabbitPublisher;
    }

    public void sendMessage(String message) {
        LOGGER.info("Message sent -> {}", message);
        reliableRabbitPublisher.convertAndSendAndConfirm(exchange, routingKey, message);
    }
}
