package com.rabbit.demo_rabbit;

import com.rabbit.demo_rabbit.dto.User;
import com.rabbit.demo_rabbit.entity.Point;
import com.rabbit.demo_rabbit.entity.PointTransaction;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.PointRepository;
import com.rabbit.demo_rabbit.repository.PointTransactionRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class MessageJsonController {

    private final UserRepository userRepository;
    private final PointRepository pointRepository;
    private final PointTransactionRepository pointTransactionRepository;

    public MessageJsonController(
            UserRepository userRepository,
            PointRepository pointRepository,
            PointTransactionRepository pointTransactionRepository) {
        this.userRepository = userRepository;
        this.pointRepository = pointRepository;
        this.pointTransactionRepository = pointTransactionRepository;
    }

    @PostMapping("/users")
    public ResponseEntity<UserEntity> createUser(@RequestBody User user) {
        UserEntity entity = new UserEntity();
        entity.setCode(user.getCode());
        entity.setFirstName(user.getFirstName());
        entity.setLastName(user.getLastName());
        return ResponseEntity.status(HttpStatus.CREATED).body(userRepository.save(entity));
    }

    @GetMapping("/users")
    public List<UserEntity> getUsers() {
        return userRepository.findAll();
    }

    @GetMapping("/points")
    public List<Point> getPoints() {
        return pointRepository.findAll();
    }

    @GetMapping("/points/transactions")
    public List<PointTransaction> getPointTransactions() {
        return pointTransactionRepository.findAll();
    }
}
