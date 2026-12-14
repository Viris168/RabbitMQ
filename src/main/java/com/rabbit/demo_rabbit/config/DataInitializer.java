package com.rabbit.demo_rabbit.config;

import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.math.BigDecimal;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DataInitializer {

    @Bean
    CommandLineRunner seedSampleData(UserRepository userRepository, ProductRepository productRepository) {
        return args -> {
            if (userRepository.count() == 0) {
                UserEntity user = new UserEntity();
                user.setFirstName("John");
                user.setLastName("Doe");
                userRepository.save(user);
            }

            if (productRepository.count() == 0) {
                Product laptop = new Product();
                laptop.setName("Laptop");
                laptop.setStock(5);
                laptop.setPrice(new BigDecimal("999.00"));
                productRepository.save(laptop);

                Product mouse = new Product();
                mouse.setName("Mouse");
                mouse.setStock(0);
                mouse.setPrice(new BigDecimal("25.00"));
                productRepository.save(mouse);
            }
        };
    }
}
