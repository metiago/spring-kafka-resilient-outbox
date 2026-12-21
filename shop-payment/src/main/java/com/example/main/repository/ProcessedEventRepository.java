package com.example.main.repository;

import com.example.main.model.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {

    /**
     * Atomically claims an event id. If another transaction is processing the same id concurrently, this blocks on the
     * primary key until that transaction ends: it returns 0 when the other commits, and 1 (the claim) when it rolls
     * back. Exactly one transaction can commit a given event id.
     *
     * @return 1 if this transaction claimed the event, 0 if it was already processed
     */
    @Modifying
    @Query(
            value = "insert into processed_events (event_id, processed_at) values (:eventId, now())"
                    + " on conflict (event_id) do nothing",
            nativeQuery = true)
    int claim(@Param("eventId") String eventId);
}
