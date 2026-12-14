package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.Point;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PointRepository extends JpaRepository<Point, Long> {
}
