package com.example.notifications;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class OrderNotificationListener {

    @RabbitListener(queues = RabbitConsumerConfig.QUEUE)
    public void onOrderCreated(OrderCreatedEvent event) {
        System.out.println("[RabbitMQ Consumer] Commande reçue : " + event.orderId()
                + " | produit=" + event.productId() + " | quantité=" + event.quantity());

        if (event.quantity() <= 0 || Long.valueOf(999L).equals(event.productId())) {
            throw new IllegalArgumentException("Commande invalide -> routage vers DLQ après retries");
        }
        System.out.println("[RabbitMQ Consumer] Notification simulée envoyée avec succès.");
    }
}
