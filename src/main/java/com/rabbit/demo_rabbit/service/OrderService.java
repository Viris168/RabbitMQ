package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.CreateOrderRequest;
import com.rabbit.demo_rabbit.dto.OrderCreatedEvent;
import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.entity.StockReservation;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.StockReservationRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {

    @Value("${rabbitmq.exchange.order}")
    private String orderExchange;

    @Value("${rabbitmq.routing.order-created}")
    private String orderCreatedRoutingKey;

    @Value("${rabbitmq.routing.payment-requested}")
    private String paymentRequestedRoutingKey;

    private final OrderRepository orderRepository;
    private final UserRepository userRepository;
    private final ProductRepository productRepository;
    private final StockReservationRepository stockReservationRepository;
    private final OutboxService outboxService;

    public OrderService(
            OrderRepository orderRepository,
            UserRepository userRepository,
            ProductRepository productRepository,
            StockReservationRepository stockReservationRepository,
            OutboxService outboxService) {
        this.orderRepository = orderRepository;
        this.userRepository = userRepository;
        this.productRepository = productRepository;
        this.stockReservationRepository = stockReservationRepository;
        this.outboxService = outboxService;
    }

    @Transactional
    public OrderEntity createOrder(CreateOrderRequest request) {
        if (request.getQuantity() == null || request.getQuantity() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Quantity must be positive");
        }

        UserEntity user = resolveUser(request.getUserId(), request.getUserCode())
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "User not found"));
        Product product = resolveProduct(request.getProductId(), request.getProductCode())
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Product not found"));

        OrderEntity order = new OrderEntity();
        order.setOrderCode(request.getOrderCode());
        order.setUser(user);
        order.setProduct(product);
        order.setQuantity(request.getQuantity());
        order.setTotalAmount(product.getPrice().multiply(BigDecimal.valueOf(request.getQuantity())));
        order.setStatus(OrderStatus.PENDING);
        order.setCreatedAt(Instant.now());

        OrderEntity savedOrder = orderRepository.save(order);
        if (savedOrder.getOrderCode() == null || savedOrder.getOrderCode().isBlank()) {
            savedOrder.setOrderCode("ord-" + savedOrder.getId());
            savedOrder = orderRepository.save(savedOrder);
        }

        outboxService.enqueue(
                orderExchange,
                orderCreatedRoutingKey,
                new OrderCreatedEvent(
                        savedOrder.getId(),
                        user.getId(),
                        product.getId(),
                        savedOrder.getQuantity()));

        return savedOrder;
    }

    @Transactional
    public OrderEntity requestPayment(Long orderId, boolean simulateFailure) {
        return requestPayment(String.valueOf(orderId), simulateFailure, null);
    }

    @Transactional
    public OrderEntity requestPayment(String orderRef, boolean simulateFailure, String cardToken) {
        OrderEntity order = resolveOrder(orderRef)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));

        if (order.getStatus() != OrderStatus.AWAITING_PAYMENT) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Payment only allowed while AWAITING_PAYMENT; current status: " + order.getStatus());
        }

        StockReservation reservation = stockReservationRepository.findByOrderId(order.getId()).orElse(null);
        if (reservation != null && reservation.getExpiresAt().isBefore(Instant.now())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Stock reservation has expired");
        }

        order.setStatus(OrderStatus.PAYMENT_PROCESSING);
        OrderEntity savedOrder = orderRepository.save(order);

        outboxService.enqueue(
                orderExchange,
                paymentRequestedRoutingKey,
                new PaymentRequestedEvent(
                        savedOrder.getId(),
                        savedOrder.getUser().getId(),
                        savedOrder.getTotalAmount(),
                        simulateFailure,
                        cardToken));

        return savedOrder;
    }

    public Optional<OrderEntity> resolveOrder(String orderRef) {
        if (orderRef == null || orderRef.isBlank()) {
            return Optional.empty();
        }
        Optional<OrderEntity> byCode = orderRepository.findByOrderCode(orderRef);
        if (byCode.isPresent()) {
            return byCode;
        }
        try {
            return orderRepository.findById(Long.parseLong(orderRef));
        } catch (NumberFormatException ignored) {
            return Optional.empty();
        }
    }

    private Optional<UserEntity> resolveUser(Long userId, String userCode) {
        if (userId != null) {
            return userRepository.findById(userId);
        }
        if (userCode != null && !userCode.isBlank()) {
            return userRepository.findByCode(userCode);
        }
        return Optional.empty();
    }

    private Optional<Product> resolveProduct(Long productId, String productCode) {
        if (productId != null) {
            return productRepository.findById(productId);
        }
        if (productCode != null && !productCode.isBlank()) {
            return productRepository.findByCode(productCode);
        }
        return Optional.empty();
    }
}
