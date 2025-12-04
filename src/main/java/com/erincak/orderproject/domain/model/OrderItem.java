package com.erincak.orderproject.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Value Object representing an item within an Order.
 *
 * VALUE OBJECT vs ENTITY:
 * - Entity: Has identity (UUID), lifecycle matters (Order, Customer)
 * - Value Object: Defined by attributes only, no identity, immutable
 *
 * Two OrderItems with same productId, quantity, and price are EQUAL.
 * We don't care about "which" OrderItem, just "what" it contains.
 *
 * @Embeddable means this class is stored as part of the parent entity,
 * not in its own table. The Order table will have order_items as a
 * collection table with these columns embedded.
 */
@Embeddable
@Getter
@NoArgsConstructor  // Required by JPA
@AllArgsConstructor
public class OrderItem {

    @Column(name = "product_id", nullable = false)
    private UUID productId;

    @Column(nullable = false)
    private int quantity;

    @Column(name = "unit_price", nullable = false, precision = 19, scale = 4)
    private BigDecimal unitPrice;

    /**
     * Calculate the total price for this line item.
     * quantity * unitPrice
     */
    public BigDecimal getTotalPrice() {
        return unitPrice.multiply(BigDecimal.valueOf(quantity));
    }
}
