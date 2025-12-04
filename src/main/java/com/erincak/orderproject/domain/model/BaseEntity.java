package com.erincak.orderproject.domain.model;

import jakarta.persistence.*;
import lombok.Getter;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/**
 * Base class for all domain entities.
 *
 * Provides:
 * - UUID-based identity (better for distributed systems than auto-increment)
 * - Automatic timestamps (createdAt, updatedAt)
 * - Domain event collection (for publishing events after save)
 *
 * Why UUID instead of Long?
 * - Can be generated without database round-trip
 * - Works across distributed systems (no conflicts)
 * - Harder to guess (security benefit)
 */
@MappedSuperclass
@Getter
public abstract class BaseEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /**
     * Domain events that occurred during this entity's lifecycle.
     * These are NOT persisted - they're published after the transaction commits.
     */
    @Transient
    private final List<DomainEvent> domainEvents = new ArrayList<>();

    /**
     * Register a domain event to be published after the entity is saved.
     */
    protected void registerEvent(DomainEvent event) {
        domainEvents.add(event);
    }

    /**
     * Get all uncommitted domain events.
     * Returns an unmodifiable list to prevent external modification.
     */
    public List<DomainEvent> getUncommittedEvents() {
        return Collections.unmodifiableList(domainEvents);
    }

    /**
     * Clear all domain events (called after publishing).
     */
    public void clearEvents() {
        domainEvents.clear();
    }
}
