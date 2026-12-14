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
                userRepository.save(user("U-1", "Alice", "User"));
                userRepository.save(user("U-2", "Bob", "User"));
            }

            if (productRepository.count() == 0) {
                productRepository.save(product("P-100", "Keyboard", 10, "50.00"));
                productRepository.save(product("P-200", "Mouse", 0, "20.00"));
                productRepository.save(product("P-300", "Headset", 1, "80.00"));
                productRepository.save(product("P-400", "Monitor", 5, "200.00"));
                productRepository.save(product("P-500", "Webcam", 5, "60.00"));
            }
        };
    }

    private static UserEntity user(String code, String firstName, String lastName) {
        UserEntity user = new UserEntity();
        user.setCode(code);
        user.setFirstName(firstName);
        user.setLastName(lastName);
        return user;
    }

    private static Product product(String code, String name, int stock, String price) {
        Product product = new Product();
        product.setCode(code);
        product.setName(name);
        product.setStock(stock);
        product.setPrice(new BigDecimal(price));
        return product;
    }
}
