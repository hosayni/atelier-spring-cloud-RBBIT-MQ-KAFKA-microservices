package com.example.product;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;

@RestController
@RequestMapping("/products")
public class ProductController {

    @Value("${message.bienvenue:Configuration locale par défaut}")
    private String welcomeMessage;

    @GetMapping("/config-test")
    public String configTest() {
        return welcomeMessage;
    }

    @GetMapping("/{id}")
    public ProductDto findById(@PathVariable Long id) {
        if (id != 1L) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Produit introuvable");
        }
        return new ProductDto(1L, "Clavier", new BigDecimal("249.90"));
    }
}
