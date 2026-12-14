package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.StockResultEvent;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PointConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(PointConsumer.class);

    private final PointRepository pointRepository;
    private final UserRepository userRepository;

    public PointConsumer(PointRepository pointRepository, UserRepository userRepository) {
        this.pointRepository = pointRepository;
        this.userRepository = userRepository;
    }

    @Transactional
    @RabbitListener(queues = {"${rabbitmq.queue.point}"})
    public void handleStockReserved(StockResultEvent event) {
        LOGGER.info("PointConsumer received StockResultEvent -> {}", event);

        if (!event.isReserved() || event.getPointsToAward() == null || event.getPointsToAward() <= 0) {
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

        point.setPoint(point.getPoint() + event.getPointsToAward());
        Point savedPoint = pointRepository.save(point);
        LOGGER.info("Awarded {} points to userId={}, total={}",
                event.getPointsToAward(), event.getUserId(), savedPoint.getPoint());
    }
}
