package com.barriodigital.requests.controller;

import com.barriodigital.requests.model.Notification;
import com.barriodigital.requests.model.RequestEntity;
import com.barriodigital.requests.model.RequestStatus;
import com.barriodigital.requests.repository.NotificationRepository;
import com.barriodigital.requests.service.RequestService;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/requests")
public class RequestController {

    @Autowired
    private RequestService service;

    @Autowired
    private NotificationRepository notificationRepository;

    @GetMapping
    public ResponseEntity<List<RequestEntity>> getAll() {
        return ResponseEntity.ok(service.getAllRequests());
    }

    @GetMapping("/{id}")
    public ResponseEntity<RequestEntity> getById(@PathVariable Long id) {
        return ResponseEntity.ok(service.getById(id));
    }

    @GetMapping("/notifications")
    public ResponseEntity<List<Notification>> getNotificationsByCitizen(@RequestParam String citizenId) {
        return ResponseEntity.ok(notificationRepository.findByCitizenIdOrderByCreatedAtDesc(citizenId));
    }

    @PostMapping
    public ResponseEntity<RequestEntity> createRequest(@Valid @RequestBody RequestEntity request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.createRequest(request));
    }

    @PutMapping("/{id}/status")
    public ResponseEntity<RequestEntity> updateStatus(
            @PathVariable Long id,
            @RequestBody Map<String, String> body) {

        RequestStatus status = RequestStatus.valueOf(body.get("status"));
        String crew = body.get("crew");

        return ResponseEntity.ok(service.updateStatus(id, status, crew));
    }

    @PostMapping("/stress-events")
    public ResponseEntity<String> simulateLoad(@RequestParam(defaultValue = "200") int count) {
        long elapsed = service.publishStressEvents(count);
        return ResponseEntity.ok(String.format("Simulación completada: %d eventos enviados en %d ms", count, elapsed));
    }
}
