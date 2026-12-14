package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.Product;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProductRepository extends JpaRepository<Product, Long> {
}
