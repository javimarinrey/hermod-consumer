package org.example.hermodconsumer.controller;

import java.util.List;
import java.util.Map;

import org.example.hermodconsumer.model.DltMessage;
import org.example.hermodconsumer.service.DltReplayService;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DltController {

    private final DltReplayService replayService;

    public DltController(DltReplayService replayService) {
        this.replayService = replayService;
    }

    // Cuenta los pendientes
    @GetMapping("/dlt/pending")
    public Map<String, Long> pending() {
        return Map.of("pendientes", replayService.pending());
    }

    // Lista los rechazados
    @GetMapping("/dlt/rejected")
    public List<DltMessage> rejected() {
        return replayService.rejected();
    }

    // Elimina los rechazados
    @DeleteMapping("/dlt/rejected")
    public List<DltMessage> discardRejected() {
        return replayService.discardRejected();
    }

    // Reenvía a HERMOD
    @PostMapping("/dlt/replay")
    public Map<String, Integer> replay() {
        return Map.of("reenviados", replayService.replay());
    }
}
