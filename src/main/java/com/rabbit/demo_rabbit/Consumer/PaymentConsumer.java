package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.publisher.OrderEventProducer;
import com.rabbit.demo_rabbit.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

@Service
public class PaymentConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(PaymentConsumer.class);

    private final PaymentService paymentService;
    private final OrderEventProducer orderEventProducer;

    public PaymentConsumer(PaymentService paymentService, OrderEventProducer orderEventProducer) {
        this.paymentService = paymentService;
        this.orderEventProducer = orderEventProducer;
    }

    @RabbitListener(queues = {"${rabbitmq.queue.payment}"})
    public void handlePaymentRequested(PaymentRequestedEvent event) {
        LOGGER.info("PaymentConsumer received PaymentRequestedEvent -> {}", event);
        PaymentResultEvent result = paymentService.processPayment(event);
        orderEventProducer.sendPaymentResult(result);
    }
}
