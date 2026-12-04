package com.example.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final ProductResilienceService productService;
    private final OrderEventPublisher rabbitPublisher;
    private final KafkaOrderPublisher kafkaPublisher;
    private final ObjectMapper objectMapper;

    public OrderController(ProductResilienceService productService,
                           OrderEventPublisher rabbitPublisher,
                           KafkaOrderPublisher kafkaPublisher,
                           ObjectMapper objectMapper) {
        this.productService = productService;
        this.rabbitPublisher = rabbitPublisher;
        this.kafkaPublisher = kafkaPublisher;
        this.objectMapper = objectMapper;
    }

    public record CreateOrder(@NotNull Long productId, @Min(1) int quantity) {}
    public record OrderResponse(String orderId, String status, ProductDto product, int quantity, BigDecimal total) {}

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public OrderResponse create(@Valid @RequestBody CreateOrder request,
                                @RequestParam(defaultValue = "feign") String mode) throws JsonProcessingException {
        ProductDto product = productService.getProduct(request.productId(), mode);
        boolean isFallback = product.price().compareTo(BigDecimal.ZERO) == 0;
        String status = isFallback ? "FALLBACK_PRODUCT_UNAVAILABLE" : "CREATED";
        BigDecimal total = product.price().multiply(BigDecimal.valueOf(request.quantity()));
        String orderId = UUID.randomUUID().toString();

        OrderCreatedEvent event = new OrderCreatedEvent(orderId, request.productId(), request.quantity(), status);
        if (!isFallback) {
            rabbitPublisher.publish(event);
            kafkaPublisher.publish(orderId, objectMapper.writeValueAsString(event));
        }

        return new OrderResponse(orderId, status, product, request.quantity(), total);
    }
}
