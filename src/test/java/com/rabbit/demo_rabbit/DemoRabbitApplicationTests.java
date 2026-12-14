package com.rabbit.demo_rabbit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.rabbit.demo_rabbit.controller.OrderController;
import com.rabbit.demo_rabbit.dto.CreateOrderRequest;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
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

    private UserEntity savedUser;
    private Product savedProduct;

    @BeforeEach
    void setUp() {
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
    void payOrderWithSufficientStockUpdatesStockStatusAndAwardsPoints() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 2)).getBody();
        assertEquals(OrderStatus.PENDING, order.getStatus());

        orderController.payOrder(order.getId());

        awaitCondition(() -> {
            OrderEntity updatedOrder = orderRepository.findById(order.getId()).orElseThrow();
            Point point = pointRepository.findByUserId(savedUser.getId()).orElse(null);
            return updatedOrder.getStatus() == OrderStatus.PAID
                    && point != null
                    && point.getPoint() == 10;
        });

        Product updatedProduct = productRepository.findById(savedProduct.getId()).orElseThrow();
        assertEquals(3, updatedProduct.getStock());

        OrderEntity secondOrder = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 1)).getBody();
        orderController.payOrder(secondOrder.getId());

        awaitCondition(() -> {
            OrderEntity updatedSecond = orderRepository.findById(secondOrder.getId()).orElseThrow();
            Point point = pointRepository.findByUserId(savedUser.getId()).orElse(null);
            return updatedSecond.getStatus() == OrderStatus.PAID
                    && point != null
                    && point.getPoint() == 20;
        });

        assertEquals(2, productRepository.findById(savedProduct.getId()).orElseThrow().getStock());
    }

    @Test
    void payOrderWithInsufficientStockMarksOutOfStockAndAwardsNoPoints() throws InterruptedException {
        OrderEntity order = orderController.createOrder(
                new CreateOrderRequest(savedUser.getId(), savedProduct.getId(), 10)).getBody();
        assertEquals(OrderStatus.PENDING, order.getStatus());

        orderController.payOrder(order.getId());

        awaitCondition(() -> orderRepository.findById(order.getId())
                .map(o -> o.getStatus() == OrderStatus.OUT_OF_STOCK)
                .orElse(false));

        Product unchangedProduct = productRepository.findById(savedProduct.getId()).orElseThrow();
        assertEquals(5, unchangedProduct.getStock());
        assertTrue(pointRepository.findByUserId(savedUser.getId()).isEmpty());
    }

    private void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(10).toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), "Condition was not satisfied within timeout");
    }
}
