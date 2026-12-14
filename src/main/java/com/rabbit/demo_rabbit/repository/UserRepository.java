package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.UserEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface UserRepository extends JpaRepository<UserEntity, Long> {
}
