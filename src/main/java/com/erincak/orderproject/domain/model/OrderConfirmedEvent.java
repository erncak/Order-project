package com.erincak.orderproject.domain.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Domain event raised when an Order is confirmed.
 *
 * This event might trigger:
 * - Payment processing
 * - Warehouse notification to prepare shipment
 * - Customer confirmation email
 */
public record OrderConfirmedEvent(
        UUID orderId,
        UUID customerId,
        Instant occurredAt
) implements DomainEvent {

    public OrderConfirmedEvent(UUID orderId, UUID customerId) {
        this(orderId, customerId, Instant.now());
    }
}
