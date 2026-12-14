package com.saga.inventory.repository;

import com.saga.inventory.entity.Outbox;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxEventRepository extends JpaRepository<Outbox, UUID> {

    List<Outbox> findTop100ByPublishedFalseOrderByCreatedAtAsc();
}
