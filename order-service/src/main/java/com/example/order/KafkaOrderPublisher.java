package com.example.order;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaOrderPublisher {
    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaOrderPublisher(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(String orderId, String jsonEvent) {
        kafkaTemplate.send("orders-events", orderId, jsonEvent)
                .whenComplete((result, error) -> {
                    if (error != null) {
                        System.err.println("[Kafka] Publication en échec : " + error.getMessage());
                    } else {
                        var m = result.getRecordMetadata();
                        System.out.printf("[Kafka] topic=%s partition=%d offset=%d%n",
                                m.topic(), m.partition(), m.offset());
                    }
                });
    }
}
