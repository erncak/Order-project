package com.erincak.orderproject.domain.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Domain event raised when a new Order is created.
 *
 * This event might trigger:
 * - Inventory reservation (Saga pattern)
 * - Email notification to customer
 * - Analytics tracking
 *
 * Using Java Record - perfect for immutable data carriers.
 * Records automatically provide: constructor, getters, equals, hashCode, toString
 */
public record OrderCreatedEvent(
        UUID orderId,
        UUID customerId,
        BigDecimal totalAmount,
        int itemCount,
        Instant occurredAt
) implements DomainEvent {

    /**
     * Convenience constructor that auto-sets occurredAt to now.
     */
    public OrderCreatedEvent(UUID orderId, UUID customerId, BigDecimal totalAmount, int itemCount) {
        this(orderId, customerId, totalAmount, itemCount, Instant.now());
    }
}
