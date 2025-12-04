package com.erincak.orderproject.domain.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Order Entity - The AGGREGATE ROOT of the Order aggregate.
 *
 * AGGREGATE ROOT means:
 * - This is the entry point to the Order aggregate
 * - All changes to OrderItems MUST go through Order
 * - External entities can only hold references to Order, not OrderItems directly
 * - Order is responsible for maintaining consistency of all its parts
 *
 * Key DDD principle: "Protect your invariants" - business rules are enforced here.
 */
@Entity
@Table(name = "orders")
@Getter
@NoArgsConstructor  // Required by JPA
public class Order extends BaseEntity {

    @Column(name = "customer_id", nullable = false)
    private UUID customerId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @ElementCollection
    @CollectionTable(
            name = "order_items",
            joinColumns = @JoinColumn(name = "order_id")
    )
    private List<OrderItem> items = new ArrayList<>();

    @Column(name = "total_amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal totalAmount;

    @Column(name = "cancellation_reason")
    private String cancellationReason;

    /**
     * FACTORY METHOD - Creates a new Order.
     *
     * Why factory method instead of constructor?
     * - Can have meaningful name (create vs new Order())
     * - Can perform validation before creating
     * - Can register domain events
     * - Can return different subtypes if needed
     */
    public static Order create(UUID customerId, List<OrderItem> items) {
        if (customerId == null) {
            throw new IllegalArgumentException("Customer ID cannot be null");
        }
        if (items == null || items.isEmpty()) {
            throw new IllegalArgumentException("Order must have at least one item");
        }

        Order order = new Order();
        order.customerId = customerId;
        order.items = new ArrayList<>(items);  // Defensive copy
        order.status = OrderStatus.PENDING;
        order.calculateTotalAmount();

        // Register domain event (will be published after save)
        order.registerEvent(new OrderCreatedEvent(
                order.getId(),
                customerId,
                order.totalAmount,
                items.size()
        ));

        return order;
    }

    /**
     * Confirm the order - moves from PENDING to CONFIRMED.
     *
     * TODO: Implement this method!
     *
     * Steps:
     * 1. Check if transition is allowed using status.canTransitionTo()
     * 2. If not allowed, throw IllegalStateException with a helpful message
     * 3. If allowed, update the status
     * 4. Register an OrderConfirmedEvent
     */
    public void confirm() {
        // TODO: Your implementation here!
        // Hint: Use the canTransitionTo method you just wrote!
        throw new UnsupportedOperationException("Implement me!");
    }

    /**
     * Cancel the order with a reason.
     */
    public void cancel(String reason) {
        if (!status.canTransitionTo(OrderStatus.CANCELLED)) {
            throw new IllegalStateException(
                    "Cannot cancel order in status: " + status
            );
        }

        this.status = OrderStatus.CANCELLED;
        this.cancellationReason = reason;

        registerEvent(new OrderCancelledEvent(
                getId(),
                customerId,
                reason
        ));
    }

    /**
     * Calculate total amount from all items.
     */
    private void calculateTotalAmount() {
        this.totalAmount = items.stream()
                .map(OrderItem::getTotalPrice)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }
}
