package com.rabbit.demo_rabbit.config;

import com.rabbit.demo_rabbit.service.DlqAlertService;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitListenerRetrySettingsCustomizer;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitTemplateCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMQConfig.class);

    @Value("${rabbitmq.exchange.order}")
    private String orderExchangeName;

    @Value("${rabbitmq.exchange.inventory}")
    private String inventoryExchangeName;

    @Value("${rabbitmq.exchange.payment}")
    private String paymentExchangeName;

    @Value("${rabbitmq.queue.string}")
    private String stringQueueName;

    @Value("${rabbitmq.routing.string}")
    private String stringRoutingKey;

    @Value("${rabbitmq.queue.inventory}")
    private String inventoryQueueName;

    @Value("${rabbitmq.queue.inventory-dlq}")
    private String inventoryDlqName;

    @Value("${rabbitmq.queue.order-status}")
    private String orderStatusQueueName;

    @Value("${rabbitmq.queue.order-status-dlq}")
    private String orderStatusDlqName;

    @Value("${rabbitmq.queue.payment}")
    private String paymentQueueName;

    @Value("${rabbitmq.queue.payment-dlq}")
    private String paymentDlqName;

    @Value("${rabbitmq.queue.inventory-commit}")
    private String inventoryCommitQueueName;

    @Value("${rabbitmq.queue.inventory-commit-dlq}")
    private String inventoryCommitDlqName;

    @Value("${rabbitmq.queue.point}")
    private String pointQueueName;

    @Value("${rabbitmq.queue.point-dlq}")
    private String pointDlqName;

    @Value("${rabbitmq.routing.order-created}")
    private String orderCreatedRoutingKey;

    @Value("${rabbitmq.routing.payment-requested}")
    private String paymentRequestedRoutingKey;

    @Value("${rabbitmq.routing.order-confirmed}")
    private String orderConfirmedRoutingKey;

    @Value("${rabbitmq.routing.stock-wildcard}")
    private String stockWildcardRoutingKey;

    @Value("${rabbitmq.routing.stock-expired}")
    private String stockExpiredRoutingKey;

    @Value("${rabbitmq.routing.payment-wildcard}")
    private String paymentWildcardRoutingKey;

    @Bean
    public TopicExchange orderExchange() {
        return new TopicExchange(orderExchangeName);
    }

    @Bean
    public TopicExchange inventoryExchange() {
        return new TopicExchange(inventoryExchangeName);
    }

    @Bean
    public TopicExchange paymentExchange() {
        return new TopicExchange(paymentExchangeName);
    }

    @Bean
    public Queue stringQueue() {
        return new Queue(stringQueueName);
    }

    @Bean
    public Queue inventoryQueue() {
        return queueWithDlq(inventoryQueueName, inventoryDlqName);
    }

    @Bean
    public Queue inventoryDlq() {
        return QueueBuilder.durable(inventoryDlqName).build();
    }

    @Bean
    public Queue orderStatusQueue() {
        return queueWithDlq(orderStatusQueueName, orderStatusDlqName);
    }

    @Bean
    public Queue orderStatusDlq() {
        return QueueBuilder.durable(orderStatusDlqName).build();
    }

    @Bean
    public Queue paymentQueue() {
        return queueWithDlq(paymentQueueName, paymentDlqName);
    }

    @Bean
    public Queue paymentDlq() {
        return QueueBuilder.durable(paymentDlqName).build();
    }

    @Bean
    public Queue inventoryCommitQueue() {
        return queueWithDlq(inventoryCommitQueueName, inventoryCommitDlqName);
    }

    @Bean
    public Queue inventoryCommitDlq() {
        return QueueBuilder.durable(inventoryCommitDlqName).build();
    }

    @Bean
    public Queue pointQueue() {
        return queueWithDlq(pointQueueName, pointDlqName);
    }

    @Bean
    public Queue pointDlq() {
        return QueueBuilder.durable(pointDlqName).build();
    }

    private Queue queueWithDlq(String queueName, String dlqName) {
        return QueueBuilder.durable(queueName)
                .withArgument("x-dead-letter-exchange", "")
                .withArgument("x-dead-letter-routing-key", dlqName)
                .build();
    }

    @Bean
    public Binding stringBinding() {
        return BindingBuilder.bind(stringQueue())
                .to(orderExchange())
                .with(stringRoutingKey);
    }

    @Bean
    public Binding inventoryBinding() {
        return BindingBuilder.bind(inventoryQueue())
                .to(orderExchange())
                .with(orderCreatedRoutingKey);
    }

    @Bean
    public Binding paymentBinding() {
        return BindingBuilder.bind(paymentQueue())
                .to(orderExchange())
                .with(paymentRequestedRoutingKey);
    }

    @Bean
    public Binding pointBinding() {
        return BindingBuilder.bind(pointQueue())
                .to(orderExchange())
                .with(orderConfirmedRoutingKey);
    }

    @Bean
    public Binding orderStatusStockBinding() {
        return BindingBuilder.bind(orderStatusQueue())
                .to(inventoryExchange())
                .with(stockWildcardRoutingKey);
    }

    @Bean
    public Binding orderStatusPaymentBinding() {
        return BindingBuilder.bind(orderStatusQueue())
                .to(paymentExchange())
                .with(paymentWildcardRoutingKey);
    }

    @Bean
    public Binding inventoryCommitPaymentBinding() {
        return BindingBuilder.bind(inventoryCommitQueue())
                .to(paymentExchange())
                .with(paymentWildcardRoutingKey);
    }

    @Bean
    public Binding inventoryCommitExpiredBinding() {
        return BindingBuilder.bind(inventoryCommitQueue())
                .to(inventoryExchange())
                .with(stockExpiredRoutingKey);
    }

    @Bean
    public MessageConverter converter() {
        return new JacksonJsonMessageConverter("com.rabbit.demo_rabbit.dto");
    }

    @Bean
    public RabbitTemplateCustomizer rabbitTemplateCustomizer() {
        return rabbitTemplate -> {
            rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
                if (!ack) {
                    LOGGER.error("Broker NACKed message correlationId={}, cause={}",
                            correlationData != null ? correlationData.getId() : null, cause);
                }
            });
            rabbitTemplate.setReturnsCallback(returned -> LOGGER.error(
                    "Unroutable message returned: exchange={}, routingKey={}, replyCode={}, replyText={}",
                    returned.getExchange(), returned.getRoutingKey(),
                    returned.getReplyCode(), returned.getReplyText()));
        };
    }

    @Bean
    public RabbitListenerRetrySettingsCustomizer rabbitListenerRetrySettingsCustomizer() {
        return settings -> settings.setExceptionExcludes(List.of(
                MessageConversionException.class,
                AmqpRejectAndDontRequeueException.class));
    }

    @Bean
    public MessageRecoverer dlqAlertingMessageRecoverer(DlqAlertService dlqAlertService) {
        RejectAndDontRequeueRecoverer delegate = new RejectAndDontRequeueRecoverer();
        return (message, cause) -> {
            dlqAlertService.recordFailureAlert(message, cause);
            delegate.recover(message, cause);
        };
    }
}
