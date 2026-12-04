package com.example.order;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

import java.math.BigDecimal;

@Service
public class ProductResilienceService {

    private final ProductClient productClient;
    private final WebClient.Builder webClientBuilder;

    public ProductResilienceService(ProductClient productClient, WebClient.Builder webClientBuilder) {
        this.productClient = productClient;
        this.webClientBuilder = webClientBuilder;
    }

    @CircuitBreaker(name = "productService", fallbackMethod = "fallbackProduct")
    @Retry(name = "productService")
    public ProductDto getProduct(Long productId, String mode) {
        if ("webclient".equalsIgnoreCase(mode)) {
            return webClientBuilder.build()
                    .get()
                    .uri("http://PRODUCT-SERVICE/products/{id}", productId)
                    .retrieve()
                    .bodyToMono(ProductDto.class)
                    .block();
        }
        return productClient.findById(productId);
    }

    public ProductDto fallbackProduct(Long productId, String mode, Throwable ex) {
        System.err.println("[FALLBACK Resilience4J] PRODUCT-SERVICE indisponible pour id="
                + productId + " | cause=" + ex.getMessage());
        return new ProductDto(productId, "Produit indisponible (Fallback)", BigDecimal.ZERO);
    }
}
