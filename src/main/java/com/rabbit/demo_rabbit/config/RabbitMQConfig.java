package com.rabbit.demo_rabbit.config;

import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    @Value("${rabbitmq.exchange.name}")
    private String exchangeName;

    @Value("${rabbitmq.queue.string}")
    private String stringQueueName;

    @Value("${rabbitmq.routing.string}")
    private String stringRoutingKey;

    @Value("${rabbitmq.queue.inventory}")
    private String inventoryQueueName;

    @Value("${rabbitmq.queue.order-status}")
    private String orderStatusQueueName;

    @Value("${rabbitmq.queue.point}")
    private String pointQueueName;

    @Value("${rabbitmq.routing.order-paid}")
    private String orderPaidRoutingKey;

    @Value("${rabbitmq.routing.stock-reserved}")
    private String stockReservedRoutingKey;

    @Value("${rabbitmq.routing.stock-failed}")
    private String stockFailedRoutingKey;

    @Bean
    public TopicExchange exchange() {
        return new TopicExchange(exchangeName);
    }

    @Bean
    public Queue stringQueue() {
        return new Queue(stringQueueName);
    }

    @Bean
    public Queue inventoryQueue() {
        return new Queue(inventoryQueueName);
    }

    @Bean
    public Queue orderStatusQueue() {
        return new Queue(orderStatusQueueName);
    }

    @Bean
    public Queue pointQueue() {
        return new Queue(pointQueueName);
    }

    @Bean
    public Binding stringBinding() {
        return BindingBuilder.bind(stringQueue())
                .to(exchange())
                .with(stringRoutingKey);
    }

    @Bean
    public Binding inventoryBinding() {
        return BindingBuilder.bind(inventoryQueue())
                .to(exchange())
                .with(orderPaidRoutingKey);
    }

    @Bean
    public Binding orderStatusReservedBinding() {
        return BindingBuilder.bind(orderStatusQueue())
                .to(exchange())
                .with(stockReservedRoutingKey);
    }

    @Bean
    public Binding orderStatusFailedBinding() {
        return BindingBuilder.bind(orderStatusQueue())
                .to(exchange())
                .with(stockFailedRoutingKey);
    }

    @Bean
    public Binding pointBinding() {
        return BindingBuilder.bind(pointQueue())
                .to(exchange())
                .with(stockReservedRoutingKey);
    }

    @Bean
    public MessageConverter converter() {
        return new JacksonJsonMessageConverter();
    }

    @Bean
    public AmqpTemplate amqpTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(converter());
        return rabbitTemplate;
    }
}
