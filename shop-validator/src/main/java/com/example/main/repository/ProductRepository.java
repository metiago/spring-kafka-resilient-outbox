package com.example.main.repository;

import com.example.main.model.Product;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

@Repository
public interface ProductRepository extends JpaRepository<Product, Long> {

    /**
     * Atomic check-and-reserve: a single conditional UPDATE, so two concurrent orders cannot both pass the stock check.
     * The row lock it takes is held until the surrounding transaction ends.
     *
     * @return 1 if the stock was reserved, 0 if the product is unknown or has insufficient stock
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            "update product p set p.amount = p.amount - :amount where p.identifier = :identifier and p.amount >= :amount")
    int decrementIfAvailable(@Param("identifier") String identifier, @Param("amount") int amount);

    /**
     * Compensates a reservation made earlier in the same transaction.
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update product p set p.amount = p.amount + :amount where p.identifier = :identifier")
    int incrementStock(@Param("identifier") String identifier, @Param("amount") int amount);
}
