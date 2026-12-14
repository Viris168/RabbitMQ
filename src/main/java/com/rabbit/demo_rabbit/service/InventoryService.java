package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.OrderPaidEvent;
import com.rabbit.demo_rabbit.dto.StockResultEvent;
import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private final ProductRepository productRepository;

    public InventoryService(ProductRepository productRepository) {
        this.productRepository = productRepository;
    }

    @Transactional
    public StockResultEvent reserveStock(OrderPaidEvent event) {
        Product product = productRepository.findById(event.getProductId()).orElse(null);
        if (product == null) {
            return buildResult(event, false, "Product not found");
        }

        int quantity = event.getQuantity() == null ? 0 : event.getQuantity();
        if (quantity <= 0) {
            return buildResult(event, false, "Invalid quantity");
        }

        if (product.getStock() < quantity) {
            return buildResult(event, false, "Insufficient stock");
        }

        product.setStock(product.getStock() - quantity);
        productRepository.save(product);
        return buildResult(event, true, "Stock reserved");
    }

    private StockResultEvent buildResult(OrderPaidEvent event, boolean reserved, String reason) {
        return new StockResultEvent(
                event.getOrderId(),
                event.getUserId(),
                event.getProductId(),
                event.getQuantity(),
                reserved,
                reserved ? event.getPointsToAward() : 0,
                reason
        );
    }
}
