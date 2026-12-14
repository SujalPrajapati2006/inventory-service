package com.saga.inventory.repository;

import com.saga.inventory.entity.Reservation;
import com.saga.inventory.entity.ReservationStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface ReservationRepository extends JpaRepository<Reservation, Long> {

    List<Reservation> findByOrderId(UUID orderId);

    List<Reservation> findByOrderIdAndStatus(UUID orderId, ReservationStatus status);

    Optional<Reservation> findByOrderIdAndProductId(UUID orderId, String productId);
}
