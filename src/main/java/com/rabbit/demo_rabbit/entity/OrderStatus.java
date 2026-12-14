package com.rabbit.demo_rabbit.entity;

public enum OrderStatus {
    PENDING,
    AWAITING_PAYMENT,
    OUT_OF_STOCK,
    PAYMENT_PROCESSING,
    CONFIRMED,
    PAYMENT_FAILED,
    CANCELLED
}
