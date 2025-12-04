package com.erincak.orderproject;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Main entry point for the Order Management System.
 *
 * This application demonstrates Hexagonal Architecture (Ports & Adapters)
 * with Domain-Driven Design principles.
 */
@SpringBootApplication
@EnableCaching
@EnableScheduling
public class OrderProjectApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderProjectApplication.class, args);
    }
}
