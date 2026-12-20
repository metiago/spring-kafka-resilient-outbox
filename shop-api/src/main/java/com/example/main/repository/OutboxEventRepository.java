package com.example.main.repository;

import com.example.main.model.OutboxEvent;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * Claims a batch of unpublished events. {@code FOR UPDATE SKIP LOCKED} row-locks the batch until the calling
     * transaction ends and makes concurrent pollers (other replicas) skip those rows instead of relaying them twice.
     * Must run inside a transaction.
     */
    @Query(
            value = "select * from outbox_events where published = false order by id limit :limit"
                    + " for update skip locked",
            nativeQuery = true)
    List<OutboxEvent> lockNextUnpublished(@Param("limit") int limit);
}
