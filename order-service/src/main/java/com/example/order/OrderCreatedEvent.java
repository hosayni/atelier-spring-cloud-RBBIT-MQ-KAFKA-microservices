package com.example.order;

public record OrderCreatedEvent(
        String orderId,
        Long productId,
        int quantity,
        String status
) {}
