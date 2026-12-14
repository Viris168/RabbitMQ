package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.publisher.OrderEventProducer;
import com.rabbit.demo_rabbit.service.EventDeduplicationService;
import com.rabbit.demo_rabbit.service.EventMessageParser;
import com.rabbit.demo_rabbit.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(PaymentConsumer.class);

    private final PaymentService paymentService;
    private final OrderEventProducer orderEventProducer;
    private final EventMessageParser messageParser;
    private final EventDeduplicationService deduplicationService;

    public PaymentConsumer(
            PaymentService paymentService,
            OrderEventProducer orderEventProducer,
            EventMessageParser messageParser,
            EventDeduplicationService deduplicationService) {
        this.paymentService = paymentService;
        this.orderEventProducer = orderEventProducer;
        this.messageParser = messageParser;
        this.deduplicationService = deduplicationService;
    }

    @Transactional
    @RabbitListener(queues = {"${rabbitmq.queue.payment}"})
    public void onMessage(Message message) {
        Object parsed = messageParser.parse(message);
        if (!(parsed instanceof PaymentRequestedEvent event)) {
            throw new MessageConversionException("Expected PaymentRequestedEvent, got " + parsed.getClass().getSimpleName());
        }
        handlePaymentRequested(event);
    }

    @Transactional
    public void handlePaymentRequested(PaymentRequestedEvent event) {
        if (!deduplicationService.tryClaim("PaymentConsumer", event.getEventId())) {
            LOGGER.info("Skipping duplicate PaymentRequestedEvent eventId={}", event.getEventId());
            return;
        }
        LOGGER.info("PaymentConsumer received PaymentRequestedEvent -> {}", event);
        PaymentResultEvent result = paymentService.processPayment(event);
        orderEventProducer.sendPaymentResult(result);
    }
}
