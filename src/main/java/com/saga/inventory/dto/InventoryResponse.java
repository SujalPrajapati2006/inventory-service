package com.saga.inventory.dto;

import com.saga.inventory.entity.Inventory;

public record InventoryResponse(
        String productId,
        int available,
        int reserved
) {
    public static InventoryResponse from(Inventory inventory) {
        return new InventoryResponse(
                inventory.getProductId(),
                inventory.getAvailable(),
                inventory.getReserved()
        );
    }
}
