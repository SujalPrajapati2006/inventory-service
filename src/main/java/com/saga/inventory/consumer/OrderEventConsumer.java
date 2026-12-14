package com.saga.inventory.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.common.events.EventEnvelope;
import com.saga.common.events.EventType;
import com.saga.common.events.OrderCreatedPayload;
import com.saga.common.events.Topics;
import com.saga.inventory.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private static final TypeReference<EventEnvelope<JsonNode>> ENVELOPE_TYPE = new TypeReference<>() {};

    private final ObjectMapper objectMapper;
    private final InventoryService inventoryService;

    @KafkaListener(
            topics = Topics.ORDER_EVENTS,
            groupId = "${spring.kafka.consumer.group-id:inventory-service}"
    )
    public void onOrderEvent(String message) {
        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("Received empty message on " + Topics.ORDER_EVENTS);
        }

        EventEnvelope<JsonNode> envelope = parseEnvelope(message);
        if (envelope.eventId() == null || envelope.eventType() == null || envelope.orderId() == null) {
            throw new IllegalArgumentException("Missing required envelope fields (eventId, eventType, or orderId)");
        }

        if (envelope.eventType() != EventType.ORDER_CREATED) {
            log.debug("Ignoring eventType={} eventId={} orderId={}",
                    envelope.eventType(), envelope.eventId(), envelope.orderId());
            return;
        }

        OrderCreatedPayload payload = parseOrderCreatedPayload(envelope.payload());
        EventEnvelope<OrderCreatedPayload> orderCreatedEvent = new EventEnvelope<>(
                envelope.eventId(),
                envelope.eventType(),
                envelope.orderId(),
                envelope.occurredAt(),
                payload
        );

        inventoryService.processOrderCreated(orderCreatedEvent);
    }

    private EventEnvelope<JsonNode> parseEnvelope(String message) {
        try {
            return objectMapper.readValue(message, ENVELOPE_TYPE);
        } catch (JsonProcessingException ex) {
            log.error("Malformed JSON received on topic={}, routing to DLT", Topics.ORDER_EVENTS, ex);
            throw new IllegalArgumentException("Malformed JSON event", ex);
        }
    }

    private OrderCreatedPayload parseOrderCreatedPayload(JsonNode payloadNode) {
        if (payloadNode == null || payloadNode.isNull()) {
            throw new IllegalArgumentException("Missing payload for ORDER_CREATED event");
        }
        try {
            return objectMapper.treeToValue(payloadNode, OrderCreatedPayload.class);
        } catch (JsonProcessingException ex) {
            log.error("Invalid ORDER_CREATED payload, routing to DLT", ex);
            throw new IllegalArgumentException("Invalid ORDER_CREATED payload", ex);
        }
    }
}
