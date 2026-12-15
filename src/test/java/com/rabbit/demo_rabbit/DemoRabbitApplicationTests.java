package com.rabbit.demo_rabbit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.rabbit.demo_rabbit.Consumer.PointConsumer;
import com.rabbit.demo_rabbit.controller.DlqController;
import com.rabbit.demo_rabbit.controller.OrderController;
import com.rabbit.demo_rabbit.dto.CreateOrderRequest;
import com.rabbit.demo_rabbit.dto.DlqMessageDto;
import com.rabbit.demo_rabbit.dto.DlqReplayCustomRequest;
import com.rabbit.demo_rabbit.dto.DlqReplayResponse;
import com.rabbit.demo_rabbit.dto.DlqSummaryDto;
import com.rabbit.demo_rabbit.dto.OrderConfirmedEvent;
import com.rabbit.demo_rabbit.dto.PayOrderRequest;
import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.entity.DlqAlert;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.entity.OutboxEvent;
import com.rabbit.demo_rabbit.entity.OutboxStatus;
import com.rabbit.demo_rabbit.entity.PaymentRecord;
import com.rabbit.demo_rabbit.entity.PaymentStatus;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.entity.ReservationStatus;
import com.rabbit.demo_rabbit.entity.StockReservation;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.publisher.OutboxRelay;
import com.rabbit.demo_rabbit.publisher.ReliableRabbitPublisher;
import com.rabbit.demo_rabbit.repository.DlqAlertRepository;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.repository.OutboxEventRepository;
import com.rabbit.demo_rabbit.repository.PaymentRecordRepository;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.PointTransactionRepository;
import com.rabbit.demo_rabbit.repository.ProcessedEventRepository;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.StockReservationRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import com.rabbit.demo_rabbit.service.DlqMonitorJob;
import com.rabbit.demo_rabbit.service.InventoryService;
import com.rabbit.demo_rabbit.service.PaymentService;
import com.rabbit.demo_rabbit.service.ReservationExpiryJob;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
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

    @Autowired
    private CachingConnectionFactory connectionFactory;

    @Autowired
    private ReliableRabbitPublisher reliableRabbitPublisher;

    @Autowired
    private OutboxRelay outboxRelay;

    @Autowired
    private DlqController dlqController;

    @Autowired
    private DlqAlertRepository dlqAlertRepository;

    @Autowired
    private DlqMonitorJob dlqMonitorJob;

    @MockitoSpyBean
    private InventoryService inventoryService;

    private UserEntity savedUser;
    private Product savedProduct;

    @BeforeEach
    void setUp() {
        reset(inventoryService);
        dlqAlertRepository.deleteAll();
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
        awaitCondition(() -> {
            OrderEntity updated = orderRepository.findById(order.getId()).orElseThrow();
            StockReservation res = stockReservationRepository.findByOrderId(order.getId()).orElseThrow();
            return updated.getStatus() == OrderStatus.PAYMENT_FAILED
                    && res.getStatus() == ReservationStatus.RELEASED;
        });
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

    @Test
    void publisherConfirmsReturnsAndMandatoryAreEnforced() {
        assertTrue(connectionFactory.isPublisherConfirms());
        assertTrue(connectionFactory.isPublisherReturns());
        Message probe = MessageBuilder.withBody("{}".getBytes(StandardCharsets.UTF_8)).build();
        assertEquals(Boolean.TRUE, rabbitTemplate.isMandatoryFor(probe));

        assertThrows(AmqpException.class, () -> reliableRabbitPublisher.convertAndSendAndConfirm(
                "order_exchange", "unroutable.routing.key", new OrderConfirmedEvent(1L, 1L, 10)));

        OutboxEvent unroutable = new OutboxEvent();
        unroutable.setExchangeName("order_exchange");
        unroutable.setRoutingKey("unroutable.routing.key");
        unroutable.setEventType(OrderConfirmedEvent.class.getName());
        unroutable.setPayload("{\"orderId\":1,\"userId\":1,\"pointsToAward\":10}");
        unroutable.setStatus(OutboxStatus.PENDING);
        unroutable.setCreatedAt(Instant.now());
        OutboxEvent saved = outboxEventRepository.save(unroutable);

        try {
            outboxRelay.publishPendingEvents();
            OutboxEvent reloaded = outboxEventRepository.findById(saved.getId()).orElseThrow();
            assertEquals(OutboxStatus.PENDING, reloaded.getStatus());
        } finally {
            outboxEventRepository.deleteById(saved.getId());
        }
    }

    @Test
    void transientDbTimeoutRetriesWithBackoffAndRecovers() throws InterruptedException {
        dlqController.purgeDlq("inventory_dlq");
        doThrow(new QueryTimeoutException("Simulated transient DB timeout 1"))
                .doThrow(new QueryTimeoutException("Simulated transient DB timeout 2"))
                .doCallRealMethod()
                .when(inventoryService)
                .reserveStock(any());

        try {
            long startMs = System.currentTimeMillis();
            OrderEntity order = orderController.createOrder(
                    new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();

            awaitCondition(() -> orderRepository.findById(order.getId())
                    .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                    .orElse(false));
            long elapsedMs = System.currentTimeMillis() - startMs;

            // Backoff: 1000ms + 2000ms = 3000ms before 3rd attempt succeeds
            assertTrue(elapsedMs >= 2500, "Expected exponential backoff >= 2500ms, got " + elapsedMs);
            verify(inventoryService, times(3)).reserveStock(any());
            assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
            assertEquals(0, inventoryDlqMessageCount());
            assertTrue(dlqAlertRepository.findAll().isEmpty());
        } finally {
            reset(inventoryService);
        }
    }

    @Test
    void exhaustedRetriesSendToDlqAlertInspectAndReplay() throws InterruptedException {
        dlqController.purgeDlq("inventory_dlq");
        doThrow(new QueryTimeoutException("Simulated persistent DB timeout"))
                .when(inventoryService)
                .reserveStock(any());

        OrderEntity order;
        try {
            order = orderController.createOrder(
                    new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();

            // 1 initial attempt + 3 retries (1s + 2s + 4s = 7s) -> lands in inventory_dlq
            awaitCondition(() -> inventoryDlqMessageCount() == 1
                    && !dlqAlertRepository.findByDlqNameOrderByIdDesc("inventory_dlq").isEmpty(), 20);

            verify(inventoryService, times(4)).reserveStock(any());
            assertEquals(OrderStatus.PENDING, orderRepository.findById(order.getId()).orElseThrow().getStatus());
            assertEquals(5, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        } finally {
            reset(inventoryService);
            doCallRealMethod().when(inventoryService).reserveStock(any());
        }

        // Monitor job detects unconsumed DLQ message and records QUEUE_DEPTH alert
        dlqMonitorJob.checkDeadLetterQueues();
        List<DlqAlert> alerts = dlqController.getAlerts(true, "inventory_dlq");
        assertTrue(alerts.stream().anyMatch(a -> "DEAD_LETTERED".equals(a.getAlertType())));
        assertTrue(alerts.stream().anyMatch(a -> "QUEUE_DEPTH".equals(a.getAlertType())));

        // Non-destructive inspection shows message details + x-death metadata without removing it
        List<DlqMessageDto> inspected = dlqController.inspectMessages("inventory_dlq", 10);
        assertEquals(1, inspected.size());
        DlqMessageDto msg = inspected.get(0);
        assertEquals("inventory_queue", msg.firstDeathQueue());
        assertEquals("rejected", msg.firstDeathReason());
        assertTrue(msg.payload().contains(String.valueOf(order.getId())));
        assertEquals(1, inventoryDlqMessageCount(), "Inspection must not remove messages from the DLQ");

        // Replay back through once the underlying issue is fixed
        DlqReplayResponse replayResponse = dlqController.replayMessages("inventory_dlq", 10, false);
        assertEquals(1, replayResponse.replayedCount());
        assertEquals(0, replayResponse.remainingCount());

        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));
        assertEquals(3, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
        assertEquals(0, inventoryDlqMessageCount());

        dlqController.acknowledgeAllAlerts();
        assertTrue(dlqController.getAlerts(true, null).isEmpty());
    }

    @Test
    void poisonMessageCanBeInspectedAndReplayedWithFixedPayload() throws InterruptedException {
        dlqController.purgeDlq("inventory_dlq");

        Message poison = MessageBuilder.withBody("{\"broken\":".getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setMessageId("poison-msg-1")
                .build();
        rabbitTemplate.send("order_exchange", "order.created", poison);

        awaitCondition(() -> inventoryDlqMessageCount() == 1
                && !dlqAlertRepository.findByDlqNameOrderByIdDesc("inventory_dlq").isEmpty());

        List<DlqMessageDto> inspected = dlqController.inspectMessages("inventory_dlq", 5);
        assertEquals(1, inspected.size());
        assertEquals("poison-msg-1", inspected.get(0).messageId());
        assertEquals("{\"broken\":", inspected.get(0).payload());

        OrderEntity manualOrder = new OrderEntity();
        manualOrder.setOrderCode("ord-fixed-1");
        manualOrder.setUser(savedUser);
        manualOrder.setProduct(savedProduct);
        manualOrder.setQuantity(1);
        manualOrder.setTotalAmount(savedProduct.getPrice());
        manualOrder.setStatus(OrderStatus.PENDING);
        manualOrder.setCreatedAt(Instant.now());
        OrderEntity savedManualOrder = orderRepository.save(manualOrder);

        DlqReplayCustomRequest fixed = new DlqReplayCustomRequest();
        fixed.setPayload("""
                {"orderId":%d,"userId":%d,"productId":%d,"quantity":1}
                """.formatted(savedManualOrder.getId(), savedUser.getId(), savedProduct.getId()));
        fixed.setContentType(MessageProperties.CONTENT_TYPE_JSON);

        DlqReplayResponse response = dlqController.replayOneWithFixedPayload("inventory_dlq", fixed);
        assertEquals(1, response.replayedCount());
        assertEquals(0, response.remainingCount());

        awaitCondition(() -> orderRepository.findById(savedManualOrder.getId())
                .map(o -> o.getStatus() == OrderStatus.AWAITING_PAYMENT)
                .orElse(false));
        assertEquals(4, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
    }

    private long inventoryDlqMessageCount() {
        return dlqController.listDlqs().stream()
                .filter(s -> "inventory_dlq".equals(s.dlqName()))
                .mapToLong(DlqSummaryDto::messageCount)
                .findFirst()
                .orElse(0L);
    }

    private void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        awaitCondition(condition, 15);
    }

    private void awaitCondition(BooleanSupplier condition, int timeoutSeconds) throws InterruptedException {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(timeoutSeconds).toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), "Condition was not satisfied within timeout");
    }
}
