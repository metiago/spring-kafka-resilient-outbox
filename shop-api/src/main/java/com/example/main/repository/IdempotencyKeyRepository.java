package com.example.main.repository;

import com.example.main.model.IdempotencyKey;
import java.time.Instant;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface IdempotencyKeyRepository extends JpaRepository<IdempotencyKey, String> {

    /**
     * Atomically claims an idempotency key with status {@code IN_PROGRESS}. If a concurrent transaction is already
     * claiming the same key, PostgreSQL blocks on the primary-key index until that transaction commits or rolls back:
     * returning 0 on commit (allowing the caller to read the committed state) or 1 on rollback (allowing a safe retry).
     */
    @Modifying
    @Query(
            value = "insert into idempotency_keys (idempotency_key, request_hash, status, created_at, expires_at)"
                    + " values (:key, :requestHash, 'IN_PROGRESS', now(), :expiresAt)"
                    + " on conflict (idempotency_key) do nothing",
            nativeQuery = true)
    int claim(
            @Param("key") String key, @Param("requestHash") String requestHash, @Param("expiresAt") Instant expiresAt);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = "update idempotency_keys set status = 'COMPLETED', response_status = :responseStatus,"
                    + " response_body = :responseBody where idempotency_key = :key",
            nativeQuery = true)
    int markCompleted(
            @Param("key") String key,
            @Param("responseStatus") int responseStatus,
            @Param("responseBody") String responseBody);
}
