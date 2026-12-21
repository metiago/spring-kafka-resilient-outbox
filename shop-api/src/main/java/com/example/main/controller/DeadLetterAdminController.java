package com.example.main.controller;

import com.example.main.dto.DeadLetterEventDTO;
import com.example.main.service.DeadLetterService;
import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/admin/dlt")
public class DeadLetterAdminController {

    private final DeadLetterService deadLetterService;

    public DeadLetterAdminController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @GetMapping
    public List<DeadLetterEventDTO> listUnresolved() {
        return deadLetterService.listUnresolved();
    }

    @PostMapping("/{id}/redrive")
    public DeadLetterEventDTO redrive(@PathVariable UUID id) {
        return deadLetterService.redrive(id);
    }

    @PostMapping("/{id}/discard")
    public DeadLetterEventDTO discard(@PathVariable UUID id) {
        return deadLetterService.discard(id);
    }
}
