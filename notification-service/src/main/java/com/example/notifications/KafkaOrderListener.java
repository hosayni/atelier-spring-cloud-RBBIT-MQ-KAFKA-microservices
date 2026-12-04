package com.example.notifications;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class KafkaOrderListener {

    @KafkaListener(topics = "orders-events", groupId = "atelier-notifications")
    public void receive(String jsonEvent) {
        System.out.println("[Kafka Consumer] Événement reçu : " + jsonEvent);
    }
}
