package com.rabbit.demo_rabbit.Consumer;

import com.rabbit.demo_rabbit.dto.User;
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
public class RabbitMQJsonConsumer {

    private static final int INITIAL_POINTS = 10;
    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMQJsonConsumer.class);

    private final UserRepository userRepository;
    private final PointRepository pointRepository;

    public RabbitMQJsonConsumer(UserRepository userRepository, PointRepository pointRepository) {
        this.userRepository = userRepository;
        this.pointRepository = pointRepository;
    }

    @Transactional
    @RabbitListener(queues = {"${rabbitmq.queue.json.name}"})
    public void consumeJsonMessage(User user) {
        LOGGER.info("Received JSON message -> {}", user);

        UserEntity userEntity = new UserEntity();
        userEntity.setFirstName(user.getFirstName());
        userEntity.setLastName(user.getLastName());
        UserEntity savedUser = userRepository.save(userEntity);

        Point point = new Point();
        point.setUser(savedUser);
        point.setPoint(INITIAL_POINTS);
        Point savedPoint = pointRepository.save(point);

        LOGGER.info("Saved user -> {} with point -> {}", savedUser, savedPoint.getPoint());
    }
}
