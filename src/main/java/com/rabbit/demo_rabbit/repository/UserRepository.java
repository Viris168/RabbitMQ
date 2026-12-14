package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.UserEntity;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface UserRepository extends JpaRepository<UserEntity, Long> {
    Optional<UserEntity> findByCode(String code);
}
