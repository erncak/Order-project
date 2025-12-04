package com.erincak.orderproject.domain.model;

import java.time.Instant;

/**
 * Marker interface for domain events.
 *
 * Domain events represent something significant that happened in the domain.
 * They are immutable facts about the past - "OrderCreated", "OrderConfirmed", etc.
 *
 * Key principles:
 * - Events are named in past tense (something already happened)
 * - Events are immutable (you can't change the past)
 * - Events contain all data needed to understand what happened
 */
public interface DomainEvent {

    /**
     * When this event occurred.
     */
    Instant occurredAt();
}
