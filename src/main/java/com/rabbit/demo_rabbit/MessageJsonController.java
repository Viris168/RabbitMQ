package com.rabbit.demo_rabbit;

import com.rabbit.demo_rabbit.dto.User;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.publisher.RabbitMQJsonProducer;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class MessageJsonController {

    private final RabbitMQJsonProducer jsonProducer;
    private final UserRepository userRepository;
    private final PointRepository pointRepository;

    public MessageJsonController(
            RabbitMQJsonProducer jsonProducer,
            UserRepository userRepository,
            PointRepository pointRepository) {
        this.jsonProducer = jsonProducer;
        this.userRepository = userRepository;
        this.pointRepository = pointRepository;
    }

    @PostMapping("/publish")
    public ResponseEntity<String> sendJsonMessage(@RequestBody User user) {
        jsonProducer.sendJsonMessage(user);
        return ResponseEntity.ok("Json message sent to RabbitMQ ...");
    }

    @GetMapping("/users")
    public List<UserEntity> getUsers() {
        return userRepository.findAll();
    }

    @GetMapping("/points")
    public List<Point> getPoints() {
        return pointRepository.findAll();
    }
}
