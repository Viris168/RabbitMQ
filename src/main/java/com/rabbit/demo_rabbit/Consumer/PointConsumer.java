package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.OrderConfirmedEvent;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.PointTransaction;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.PointTransactionRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PointConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(PointConsumer.class);

    private final PointRepository pointRepository;
    private final PointTransactionRepository pointTransactionRepository;
    private final UserRepository userRepository;

    public PointConsumer(
            PointRepository pointRepository,
            PointTransactionRepository pointTransactionRepository,
            UserRepository userRepository) {
        this.pointRepository = pointRepository;
        this.pointTransactionRepository = pointTransactionRepository;
        this.userRepository = userRepository;
    }

    @Transactional
    @RabbitListener(queues = {"${rabbitmq.queue.point}"})
    public void handleOrderConfirmed(OrderConfirmedEvent event) {
        LOGGER.info("PointConsumer received OrderConfirmedEvent -> {}", event);

        if (pointTransactionRepository.existsByOrderId(event.getOrderId())) {
            LOGGER.info("Skipping duplicate OrderConfirmedEvent for orderId={}", event.getOrderId());
            return;
        }

        int pointsToAward = event.getPointsToAward() == null ? 0 : event.getPointsToAward();
        if (pointsToAward <= 0) {
            return;
        }

        Point point = pointRepository.findByUserId(event.getUserId()).orElseGet(() -> {
            UserEntity user = userRepository.findById(event.getUserId()).orElse(null);
            if (user == null) {
                return null;
            }
            Point created = new Point();
            created.setUser(user);
            created.setPoint(0);
            return created;
        });

        if (point == null) {
            LOGGER.warn("User not found for userId={}", event.getUserId());
            return;
        }

        PointTransaction tx = new PointTransaction();
        tx.setOrderId(event.getOrderId());
        tx.setUserId(event.getUserId());
        tx.setPoints(pointsToAward);
        tx.setCreatedAt(Instant.now());
        pointTransactionRepository.save(tx);

        point.setPoint(point.getPoint() + pointsToAward);
        Point savedPoint = pointRepository.save(point);
        LOGGER.info("Awarded {} points for orderId={} to userId={}, total={}",
                pointsToAward, event.getOrderId(), event.getUserId(), savedPoint.getPoint());
    }
}
