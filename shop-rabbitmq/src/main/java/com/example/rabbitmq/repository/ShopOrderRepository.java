package com.example.rabbitmq.repository;

import com.example.rabbitmq.model.ShopOrder;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ShopOrderRepository extends JpaRepository<ShopOrder, Long> {

    Optional<ShopOrder> findByIdentifier(String identifier);
}
