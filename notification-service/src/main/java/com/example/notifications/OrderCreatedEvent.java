package com.example.notifications;

public record OrderCreatedEvent(
        String orderId,
        Long productId,
        int quantity,
        String status
) {}
