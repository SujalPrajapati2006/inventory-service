package com.saga.inventory.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.common.events.EventEnvelope;
import com.saga.common.events.EventType;
import com.saga.common.events.OrderCreatedPayload;
import com.saga.common.events.OrderLine;
import com.saga.inventory.dto.InventoryFailedPayload;
import com.saga.inventory.dto.InventoryReservedPayload;
import com.saga.inventory.dto.InventoryReservedPayload.ReservedItem;
import com.saga.inventory.dto.InventoryResponse;
import com.saga.inventory.entity.Inventory;
import com.saga.inventory.entity.Outbox;
import com.saga.inventory.entity.Reservation;
import com.saga.inventory.entity.ReservationStatus;
import com.saga.inventory.exception.ProductNotFoundException;
import com.saga.inventory.repository.InventoryRepository;
import com.saga.inventory.repository.OutboxEventRepository;
import com.saga.inventory.repository.ProcessedEventRepository;
import com.saga.inventory.repository.ReservationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

    private static final String AGGREGATE_TYPE_INVENTORY = "inventory";

    private final InventoryRepository inventoryRepository;
    private final ReservationRepository reservationRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional(readOnly = true)
    public List<InventoryResponse> getAllInventory() {
        return inventoryRepository.findAll().stream()
                .map(InventoryResponse::from)
                .toList();
    }

    @Transactional(readOnly = true)
    public InventoryResponse getInventory(String productId) {
        return inventoryRepository.findById(productId)
                .map(InventoryResponse::from)
                .orElseThrow(() -> new ProductNotFoundException(productId));
    }

    /**
     * Atomically reserves stock for all items in an ORDER_CREATED event, or emits INVENTORY_FAILED.
     */
    @Transactional
    public void processOrderCreated(EventEnvelope<OrderCreatedPayload> envelope) {
        // 1-2. Register event ID atomically; skip if already processed.
        if (processedEventRepository.insertIfNotExists(envelope.eventId()) == 0) {
            log.info("Duplicate ORDER_CREATED eventId={} orderId={}, skipping",
                    envelope.eventId(), envelope.orderId());
            return;
        }

        List<OrderLine> items = envelope.payload().items();
        if (items == null || items.isEmpty()) {
            saveFailedOutboxEvent(envelope.orderId(), "Order contains no items");
            return;
        }

        // 3-4. Aggregate duplicate product lines and sort product IDs to prevent lock deadlocks.
        Map<String, Integer> requestedQuantities = aggregateAndSortItems(items);

        // 5. Lock all required inventory rows in sorted product_id order.
        List<String> sortedProductIds = List.copyOf(requestedQuantities.keySet());
        Map<String, Inventory> lockedInventory = inventoryRepository
                .findAllByProductIdInForUpdate(sortedProductIds)
                .stream()
                .collect(Collectors.toMap(Inventory::getProductId, Function.identity()));

        // 6-7. Validate product existence, positive quantities, and available stock.
        String failureReason = validateAvailability(requestedQuantities, lockedInventory);
        if (failureReason != null) {
            // 8. Any check failed: emit INVENTORY_FAILED and return normally without reserving.
            log.warn("Inventory reservation failed for orderId={}: {}", envelope.orderId(), failureReason);
            saveFailedOutboxEvent(envelope.orderId(), failureReason);
            return;
        }

        // 9. Update inventory, create reservations, and emit INVENTORY_RESERVED.
        reserveStock(envelope.orderId(), requestedQuantities, lockedInventory);
    }

    private static Map<String, Integer> aggregateAndSortItems(List<OrderLine> items) {
        Map<String, Integer> aggregated = new TreeMap<>();
        for (OrderLine item : items) {
            aggregated.merge(item.productId(), item.quantity(), Integer::sum);
        }
        return aggregated;
    }

    private static String validateAvailability(
            Map<String, Integer> requestedQuantities,
            Map<String, Inventory> lockedInventory) {
        List<String> failures = new ArrayList<>();
        for (Map.Entry<String, Integer> entry : requestedQuantities.entrySet()) {
            String productId = entry.getKey();
            int quantity = entry.getValue();
            if (quantity <= 0) {
                failures.add("Invalid quantity for product " + productId + ": " + quantity);
                continue;
            }
            Inventory inventory = lockedInventory.get(productId);
            if (inventory == null) {
                failures.add("Product not found: " + productId);
            } else if (inventory.getAvailable() < quantity) {
                failures.add("Insufficient stock for product " + productId
                        + ": available=" + inventory.getAvailable()
                        + ", requested=" + quantity);
            }
        }
        return failures.isEmpty() ? null : String.join("; ", failures);
    }

    private void reserveStock(
            UUID orderId,
            Map<String, Integer> requestedQuantities,
            Map<String, Inventory> lockedInventory) {
        List<Inventory> updatedInventories = new ArrayList<>(requestedQuantities.size());
        List<Reservation> reservations = new ArrayList<>(requestedQuantities.size());
        List<ReservedItem> reservedItems = new ArrayList<>(requestedQuantities.size());

        for (Map.Entry<String, Integer> entry : requestedQuantities.entrySet()) {
            String productId = entry.getKey();
            int quantity = entry.getValue();

            Inventory inventory = lockedInventory.get(productId);
            inventory.setAvailable(inventory.getAvailable() - quantity);
            inventory.setReserved(inventory.getReserved() + quantity);
            updatedInventories.add(inventory);

            reservations.add(Reservation.builder()
                    .orderId(orderId)
                    .productId(productId)
                    .quantity(quantity)
                    .status(ReservationStatus.RESERVED)
                    .build());

            reservedItems.add(new ReservedItem(productId, quantity));
        }

        inventoryRepository.saveAll(updatedInventories);
        reservationRepository.saveAll(reservations);
        saveOutboxEvent(EventType.INVENTORY_RESERVED, orderId, new InventoryReservedPayload(reservedItems));
        log.info("Reserved inventory for orderId={} itemCount={}", orderId, reservedItems.size());
    }

    private void saveFailedOutboxEvent(UUID orderId, String reason) {
        saveOutboxEvent(EventType.INVENTORY_FAILED, orderId, new InventoryFailedPayload(reason));
    }

    private <T> void saveOutboxEvent(EventType eventType, UUID orderId, T payload) {
        EventEnvelope<T> outboxEnvelope = EventEnvelope.of(eventType, orderId, payload);
        Outbox outbox = Outbox.builder()
                .id(outboxEnvelope.eventId())
                .aggregateType(AGGREGATE_TYPE_INVENTORY)
                .aggregateId(orderId.toString())
                .type(eventType.name())
                .payload(serializeEnvelope(outboxEnvelope))
                .build();
        outboxEventRepository.save(outbox);
    }

    private String serializeEnvelope(EventEnvelope<?> envelope) {
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize outbox event payload", ex);
        }
    }
}
