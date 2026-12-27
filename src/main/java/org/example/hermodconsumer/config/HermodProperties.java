package org.example.hermodconsumer.config;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("hermod")
public record HermodProperties(
        String topic,
        String retryTopic,
        String dltTopic,
        List<Duration> retryDelays,
        int retryConcurrency) {

    public int maxRetries() {
        return retryDelays.size();
    }
}
