package com.erincak.orderproject.domain.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Domain event raised when an Order is cancelled.
 *
 * This event might trigger:
 * - Inventory release (undo reservation)
 * - Refund processing
 * - Customer notification
 */
public record OrderCancelledEvent(
        UUID orderId,
        UUID customerId,
        String reason,
        Instant occurredAt
) implements DomainEvent {

    public OrderCancelledEvent(UUID orderId, UUID customerId, String reason) {
        this(orderId, customerId, reason, Instant.now());
    }
}
