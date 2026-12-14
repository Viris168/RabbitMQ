package com.rabbit.demo_rabbit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.rabbit.demo_rabbit.Consumer.RabbitMQJsonConsumer;
import com.rabbit.demo_rabbit.dto.User;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
class DemoRabbitApplicationTests {

    @Autowired
    private RabbitMQJsonConsumer rabbitMQJsonConsumer;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private PointRepository pointRepository;

    @BeforeEach
    void setUp() {
        pointRepository.deleteAll();
        userRepository.deleteAll();
    }

    @Test
    void contextLoads() {
    }

    @Test
    void consumeJsonMessageSavesUserAndCreatesPointWith10() {
        User user = new User();
        user.setId(1);
        user.setFirstName("John");
        user.setLastName("Doe");

        rabbitMQJsonConsumer.consumeJsonMessage(user);

        List<UserEntity> users = userRepository.findAll();
        assertEquals(1, users.size());
        assertEquals("John", users.get(0).getFirstName());
        assertEquals("Doe", users.get(0).getLastName());

        List<Point> points = pointRepository.findAll();
        assertEquals(1, points.size());
        assertNotNull(points.get(0).getUser());
        assertEquals(users.get(0).getId(), points.get(0).getUser().getId());
        assertEquals(10, points.get(0).getPoint());
    }
}
