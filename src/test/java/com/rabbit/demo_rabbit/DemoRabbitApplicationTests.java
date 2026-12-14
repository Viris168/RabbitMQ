package com.rabbit.demo_rabbit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.rabbit.demo_rabbit.Consumer.PointConsumer;
import com.rabbit.demo_rabbit.controller.OrderController;
import com.rabbit.demo_rabbit.dto.CreateOrderRequest;
import com.rabbit.demo_rabbit.dto.OrderConfirmedEvent;
import com.rabbit.demo_rabbit.dto.PayOrderRequest;
import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.entity.PaymentRecord;
import com.rabbit.demo_rabbit.entity.PaymentStatus;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.entity.ReservationStatus;
import com.rabbit.demo_rabbit.entity.StockReservation;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.repository.OutboxEventRepository;
import com.rabbit.demo_rabbit.repository.PaymentRecordRepository;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.PointTransactionRepository;
import com.rabbit.demo_rabbit.repository.ProcessedEventRepository;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.StockReservationRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import com.rabbit.demo_rabbit.service.PaymentService;
import com.rabbit.demo_rabbit.service.ReservationExpiryJob;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest
@ActiveProfiles("test")
class DemoRabbitApplicationTests {

    @Autowired
    private OrderController orderController;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private PointRepository pointRepository;

    @Autowired
    private PointTransactionRepository pointTransactionRepository;

    @Autowired
    private StockReservationRepository stockReservationRepository;

    @Autowired
    private PaymentRecordRepository paymentRecordRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private PointConsumer pointConsumer;

    @Autowired
    private PaymentService paymentService;

    @Autowired
    private ReservationExpiryJob reservationExpiryJob;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    private UserEntity savedUser;
    private Product savedProduct;

    @BeforeEach
    void setUp() {
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        pointTransactionRepository.deleteAll();
        paymentRecordRepository.deleteAll();
        stockReservationRepository.deleteAll();
        orderRepository.deleteAll();
        pointRepository.deleteAll();
        productRepository.deleteAll();
        userRepository.deleteAll();

        UserEntity user = new UserEntity();
        user.setFirstName("John");
        user.setLastName("Doe");
        savedUser = userRepository.save(user);

        Product product = new Product();
        product.setName("Laptop");
        product.setStock(5);
        product.setPrice(new BigDecimal("500.00"));
        savedProduct = productRepository.save(product);
    }

    @Test
    void contextLoads() {
    }

    @Test
    void happyPathOrderPayConfirmCommitAndIdempotentPoints() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();
        assertEquals(OrderStatus.PENDING, order.getStatus());

        // Wait for Step 1: inventory reserves stock & order becomes AWAITING_PAYMENT
        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));

        assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        StockReservation reservation = stockReservationRepository.findByOrderId(order.getId()).orElseThrow();
        assertEquals(ReservationStatus.RESERVED, reservation.getStatus());

        // Step 2 & 3: Click Pay -> payment succeeds -> CONFIRMED + COMMITTED + 10 points
        orderController.payOrder(order.getId(), false);

        awaitCondition(() -> {
            OrderEntity updated = orderRepository.findById(order.getId()).orElseThrow();
            StockReservation res = stockReservationRepository.findByOrderId(order.getId()).orElseThrow();
            Point point = pointRepository.findByUserId(savedUser.getId()).orElse(null);
            return updated.getStatus() == OrderStatus.CONFIRMED
                    && res.getStatus() == ReservationStatus.COMMITTED
                    && point != null
                    && point.getPoint() == 10;
        });

        assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        PaymentRecord payment = paymentRecordRepository.findByOrderId(order.getId()).orElseThrow();
        assertEquals(PaymentStatus.SUCCEEDED, payment.getStatus());

        // Idempotency checks: duplicate order.confirmed & duplicate payment processing
        pointConsumer.handleOrderConfirmed(new OrderConfirmedEvent(order.getId(), savedUser.getId(), 10));
        assertEquals(10, pointRepository.findByUserId(savedUser.getId()).orElseThrow().getPoint());

        PaymentResultEvent replay = paymentService.processPayment(
                new PaymentRequestedEvent(order.getId(), savedUser.getId(), order.getTotalAmount(), false));
        assertTrue(replay.isSucceeded());
        assertEquals(payment.getGatewayTransactionId(), replay.getGatewayTransactionId());
        assertEquals(1, paymentRecordRepository.count());
    }

    @Test
    void outOfStockSetsStatusOutOfStockAndBlocksPay() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 99)).getBody();

        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.OUT_OF_STOCK)
                .orElse(false));

        assertEquals(5, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        assertTrue(stockReservationRepository.findByOrderId(order.getId()).isEmpty());
        assertTrue(pointRepository.findByUserId(savedUser.getId()).isEmpty());

        assertThrows(ResponseStatusException.class, () -> orderController.payOrder(order.getId(), false));
    }

    @Test
    void paymentFailureReleasesStockAndAwardsNoPoints() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();

        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));
        assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());

        orderController.payOrder(order.getId(), true);

        awaitCondition(() -> {
            OrderEntity updated = orderRepository.findById(order.getId()).orElseThrow();
            StockReservation res = stockReservationRepository.findByOrderId(order.getId()).orElseThrow();
            return updated.getStatus() == OrderStatus.PAYMENT_FAILED
                    && res.getStatus() == ReservationStatus.RELEASED;
        });

        assertEquals(5, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        assertTrue(pointRepository.findByUserId(savedUser.getId()).isEmpty());
        assertEquals(PaymentStatus.FAILED, paymentRecordRepository.findByOrderId(order.getId()).orElseThrow().getStatus());
    }

    @Test
    void expiredReservationReleasesStockAndCancelsOrder() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();

        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));
        assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());

        StockReservation reservation = stockReservationRepository.findByOrderId(order.getId()).orElseThrow();
        reservation.setExpiresAt(Instant.now().minusSeconds(5));
        stockReservationRepository.save(reservation);

        reservationExpiryJob.expireTimedOutReservations();

        awaitCondition(() -> {
            OrderEntity updated = orderRepository.findById(order.getId()).orElseThrow();
            StockReservation res = stockReservationRepository.findByOrderId(order.getId()).orElseThrow();
            return updated.getStatus() == OrderStatus.CANCELLED
                    && res.getStatus() == ReservationStatus.EXPIRED;
        });

        assertEquals(5, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        assertTrue(pointRepository.findByUserId(savedUser.getId()).isEmpty());
    }

    @Test
    void duplicatePaymentEnvelopeWithSameEventIdIsSkipped() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();
        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));

        String envelope = """
                {
                  "eventId": "evt-0002",
                  "correlationId": "%s",
                  "version": 1,
                  "occurredAt": "2026-12-14T10:01:00Z",
                  "type": "payment.succeeded",
                  "data": {
                    "orderId": "%s",
                    "amount": 1000,
                    "paymentId": "pay-9001"
                  }
                }
                """.formatted(order.getOrderCode(), order.getOrderCode());
        Message msg1 = MessageBuilder.withBody(envelope.getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .build();
        Message msg2 = MessageBuilder.withBody(envelope.getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .build();

        rabbitTemplate.send("payment_exchange", "payment.succeeded", msg1);
        rabbitTemplate.send("payment_exchange", "payment.succeeded", msg2);

        awaitCondition(() -> {
            OrderEntity updated = orderRepository.findById(order.getId()).orElseThrow();
            Point pt = pointRepository.findByUserId(savedUser.getId()).orElse(null);
            return updated.getStatus() == OrderStatus.CONFIRMED && pt != null && pt.getPoint() == 10;
        });

        Thread.sleep(300);
        assertEquals(1, pointTransactionRepository.count());
        assertEquals(10, pointRepository.findByUserId(savedUser.getId()).orElseThrow().getPoint());
        assertEquals(ReservationStatus.COMMITTED,
                stockReservationRepository.findByOrderId(order.getId()).orElseThrow().getStatus());
    }

    @Test
    void cardTokenDeclineReleasesStockAndPoisonMessageLandsInDlq() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 1)).getBody();
        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));

        orderController.payOrder(order.getOrderCode(), false, null, new PayOrderRequest("tok_decline", null));
        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.PAYMENT_FAILED)
                .orElse(false));
        assertEquals(5, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());

        RabbitAdmin admin = new RabbitAdmin(rabbitTemplate);
        admin.purgeQueue("inventory_dlq", false);

        Message poison = MessageBuilder.withBody("not json".getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_TEXT_PLAIN)
                .build();
        rabbitTemplate.send("order_exchange", "order.created", poison);

        OrderEntity validAfterPoison = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();

        awaitCondition(() -> orderRepository.findById(validAfterPoison.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));
        awaitCondition(() -> {
            Message dlqMsg = rabbitTemplate.receive("inventory_dlq");
            return dlqMsg != null;
        });
        assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
    }

    private void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(15).toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), "Condition was not satisfied within timeout");
    }
}
