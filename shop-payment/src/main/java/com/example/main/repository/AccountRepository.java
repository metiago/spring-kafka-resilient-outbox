package com.example.main.repository;

import com.example.main.model.Account;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface AccountRepository extends JpaRepository<Account, String> {

    /**
     * Acquires a row-level {@code FOR UPDATE} lock on a single account. Callers locking multiple accounts must invoke
     * this in lexicographical order of {@code accountId} to prevent deadlocks.
     */
    @Query(value = "select * from accounts where account_id = :accountId for update", nativeQuery = true)
    Optional<Account> findByIdForUpdate(@Param("accountId") String accountId);
}
