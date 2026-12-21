package com.example.rabbitmq.controller;

import com.example.rabbitmq.dto.ShopOrderEvent;
import com.example.rabbitmq.model.ShopOrder;
import com.example.rabbitmq.service.ShopOrderService;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/rabbit/orders")
public class ShopOrderController {

    private final ShopOrderService service;

    public ShopOrderController(ShopOrderService service) {
        this.service = service;
    }

    public record CreateOrderRequest(String buyerIdentifier) {}

    @GetMapping
    public List<ShopOrder> listOrders() {
        return service.findAll();
    }

    @PostMapping
    public ShopOrderEvent createOrder(@RequestBody CreateOrderRequest request) {
        return service.createOrder(request.buyerIdentifier());
    }
}
