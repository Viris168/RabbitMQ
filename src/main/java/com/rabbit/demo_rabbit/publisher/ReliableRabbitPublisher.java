package com.rabbit.demo_rabbit.publisher;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Sends messages via RabbitTemplate and waits for correlated publisher confirms
 * and mandatory return checks so unconfirmed or unroutable messages raise an exception.
 */
@Component
public class ReliableRabbitPublisher {

    private final RabbitTemplate rabbitTemplate;
    private final long confirmTimeoutMs;

    public ReliableRabbitPublisher(
            RabbitTemplate rabbitTemplate,
            @Value("${app.rabbitmq.confirm-timeout-ms:5000}") long confirmTimeoutMs) {
        this.rabbitTemplate = rabbitTemplate;
        this.confirmTimeoutMs = confirmTimeoutMs;
    }

    public void convertAndSendAndConfirm(String exchange, String routingKey, Object payload) {
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(exchange, routingKey, payload, correlationData);
        awaitConfirmAndReturns(exchange, routingKey, correlationData);
    }

    public void sendAndConfirm(String exchange, String routingKey, Message message) {
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.send(exchange, routingKey, message, correlationData);
        awaitConfirmAndReturns(exchange, routingKey, correlationData);
    }

    private void awaitConfirmAndReturns(String exchange, String routingKey, CorrelationData correlationData) {
        CorrelationData.Confirm confirm;
        try {
            confirm = correlationData.getFuture().get(confirmTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AmqpException(
                    "Interrupted waiting for broker confirm for exchange=" + exchange + ", routingKey=" + routingKey,
                    ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new AmqpException(
                    "Failed waiting for broker confirm for exchange=" + exchange + ", routingKey=" + routingKey,
                    ex);
        }

        if (confirm == null || !confirm.ack()) {
            String reason = confirm != null ? confirm.reason() : "null confirm";
            throw new AmqpException(
                    "Broker NACKed message for exchange=" + exchange + ", routingKey=" + routingKey + ", reason=" + reason);
        }

        ReturnedMessage returned = correlationData.getReturned();
        if (returned != null) {
            throw new AmqpException(
                    "Message was returned (unroutable) for exchange=" + exchange
                            + ", routingKey=" + routingKey
                            + ", replyCode=" + returned.getReplyCode()
                            + ", replyText=" + returned.getReplyText());
        }
    }
}
