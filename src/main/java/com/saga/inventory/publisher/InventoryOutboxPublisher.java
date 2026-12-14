package com.saga.inventory.publisher;

import com.saga.common.events.Topics;
import com.saga.inventory.entity.Outbox;
import com.saga.inventory.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Temporary outbox poller that publishes unpublished inventory outbox rows to Kafka
 * until Debezium CDC is enabled.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryOutboxPublisher {

    private static final long SEND_TIMEOUT_SECONDS = 10L;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval-ms:5000}")
    public void publishPendingEvents() {
        List<Outbox> pendingEvents = outboxEventRepository.findTop100ByPublishedFalseOrderByCreatedAtAsc();
        if (pendingEvents.isEmpty()) {
            return;
        }

        log.debug("Found {} unpublished inventory outbox event(s)", pendingEvents.size());
        for (Outbox event : pendingEvents) {
            try {
                kafkaTemplate.send(Topics.INVENTORY_EVENTS, event.getAggregateId(), event.getPayload())
                        .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                event.setPublished(true);
                event.setPublishedAt(Instant.now());
                outboxEventRepository.save(event);

                log.info("Published outbox event id={} type={} aggregateId={} to topic={}",
                        event.getId(), event.getType(), event.getAggregateId(), Topics.INVENTORY_EVENTS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.warn("Inventory outbox publishing interrupted at event id={}", event.getId(), ex);
                break;
            } catch (Exception ex) {
                log.error("Failed to publish inventory outbox event id={} type={} aggregateId={}",
                        event.getId(), event.getType(), event.getAggregateId(), ex);
                break;
            }
        }
    }
}
