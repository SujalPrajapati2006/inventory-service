package com.saga.inventory.dto;

import java.util.List;

public record InventoryReservedPayload(List<ReservedItem> items) {

    public record ReservedItem(String productId, int quantity) {
    }
}
