package org.example.hermodconsumer.service;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Publica hermod_dlt_pending: mensajes de la DLT sin reenviar. */
@Slf4j
@Component
public class DltMetrics {

    private final DltReplayService replayService;
    private volatile double pending = Double.NaN; // NaN = desconocido

    public DltMetrics(DltReplayService replayService, MeterRegistry registry) {
        this.replayService = replayService;
        Gauge.builder("hermod.dlt.pending", this, metrics -> metrics.pending)
                .description("Mensajes de la DLT sin reenviar")
                .register(registry);
    }

    // Cada X tiempo cuenta los pendientes y publica hermod_dlt_pending
    @Scheduled(fixedDelayString = "${hermod.dlt-check-interval}")
    void refresh() {
        try {
            pending = replayService.pending();
        }
        catch (RuntimeException e) {
            pending = Double.NaN; // mejor "desconocido" que un 0 falso
            log.warn("No se pudo consultar la DLT: {}", e.getMessage());
        }
    }
}
