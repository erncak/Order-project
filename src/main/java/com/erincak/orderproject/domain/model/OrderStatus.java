package com.erincak.orderproject.domain.model;

/**
 * Represents the lifecycle states of an Order.
 *
 * This enum implements the STATE MACHINE pattern - it defines
 * which transitions are valid between states.
 *
 * Valid transitions:
 *   PENDING → CONFIRMED (order accepted)
 *   PENDING → CANCELLED (customer cancelled)
 *   CONFIRMED → SHIPPED (order sent out)
 *   CONFIRMED → CANCELLED (cancelled before shipping)
 *   SHIPPED → DELIVERED (customer received)
 *
 * Invalid transitions (examples):
 *   DELIVERED → anything (final state)
 *   CANCELLED → anything (final state)
 *   SHIPPED → CANCELLED (too late to cancel)
 */
public enum OrderStatus {
    PENDING,
    CONFIRMED,
    SHIPPED,
    DELIVERED,
    CANCELLED;

    /**
     * Check if transitioning to the new status is allowed.
     *
     * @param newStatus the target status
     * @return true if the transition is valid, false otherwise
     */
    public boolean canTransitionTo(OrderStatus newStatus) {
        return switch (this) {
            case PENDING -> newStatus == CONFIRMED || newStatus == CANCELLED;
            case CONFIRMED -> newStatus == SHIPPED || newStatus == CANCELLED;
            case SHIPPED -> newStatus == DELIVERED;
            case DELIVERED, CANCELLED -> false;
        };
    }
}
