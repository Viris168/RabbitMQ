package com.rabbit.demo_rabbit.controller;

import com.rabbit.demo_rabbit.dto.CreateOrderRequest;
import com.rabbit.demo_rabbit.dto.PayOrderRequest;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OutboxEvent;
import com.rabbit.demo_rabbit.entity.PaymentRecord;
import com.rabbit.demo_rabbit.entity.ProcessedEvent;
import com.rabbit.demo_rabbit.entity.StockReservation;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.repository.OutboxEventRepository;
import com.rabbit.demo_rabbit.repository.PaymentRecordRepository;
import com.rabbit.demo_rabbit.repository.ProcessedEventRepository;
import com.rabbit.demo_rabbit.repository.StockReservationRepository;
import com.rabbit.demo_rabbit.service.OrderService;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

    private final OrderService orderService;
    private final OrderRepository orderRepository;
    private final StockReservationRepository stockReservationRepository;
    private final PaymentRecordRepository paymentRecordRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;

    public OrderController(
            OrderService orderService,
            OrderRepository orderRepository,
            StockReservationRepository stockReservationRepository,
            PaymentRecordRepository paymentRecordRepository,
            OutboxEventRepository outboxEventRepository,
            ProcessedEventRepository processedEventRepository) {
        this.orderService = orderService;
        this.orderRepository = orderRepository;
        this.stockReservationRepository = stockReservationRepository;
        this.paymentRecordRepository = paymentRecordRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.processedEventRepository = processedEventRepository;
    }

    @PostMapping
    public ResponseEntity<OrderEntity> createOrder(@RequestBody CreateOrderRequest request) {
        OrderEntity created = orderService.createOrder(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    public ResponseEntity<OrderEntity> payOrder(Long orderId, boolean fail) {
        OrderEntity updated = orderService.requestPayment(orderId, fail);
        return ResponseEntity.accepted().body(updated);
    }

    @PostMapping("/{orderRef}/pay")
    public ResponseEntity<OrderEntity> payOrder(
            @PathVariable String orderRef,
            @RequestParam(name = "fail", defaultValue = "false") boolean fail,
            @RequestParam(name = "cardToken", required = false) String cardToken,
            @RequestBody(required = false) PayOrderRequest body) {
        boolean effectiveFail = fail || (body != null && Boolean.TRUE.equals(body.getFail()));
        String effectiveToken = cardToken != null ? cardToken : (body != null ? body.getCardToken() : null);
        OrderEntity updated = orderService.requestPayment(orderRef, effectiveFail, effectiveToken);
        return ResponseEntity.accepted().body(updated);
    }

    @GetMapping
    public List<OrderEntity> getOrders() {
        return orderRepository.findAll();
    }

    @GetMapping("/{orderRef}")
    public OrderEntity getOrder(@PathVariable String orderRef) {
        return orderService.resolveOrder(orderRef)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));
    }

    @GetMapping("/reservations")
    public List<StockReservation> getReservations() {
        return stockReservationRepository.findAll();
    }

    @GetMapping("/payments")
    public List<PaymentRecord> getPayments() {
        return paymentRecordRepository.findAll();
    }

    @GetMapping("/outbox")
    public List<OutboxEvent> getOutboxEvents() {
        return outboxEventRepository.findAll();
    }

    @GetMapping("/processed-events")
    public List<ProcessedEvent> getProcessedEvents() {
        return processedEventRepository.findAll();
    }
}
