package org.example.hermodconsumer.service;

import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.example.hermodconsumer.error.MessageRejectedException;
import org.example.hermodconsumer.error.ServiceUnavailableException;
import org.example.hermodconsumer.model.HermodMessage;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

@Service
public class MessageForwarder {

    private final RestClient restClient;
    private final JsonMapper jsonMapper;

    public MessageForwarder(RestClient.Builder builder, JsonMapper jsonMapper) {
        this.restClient = builder.build(); // timeouts: spring.http.clients.*
        this.jsonMapper = jsonMapper;
    }

    public void forward(String payload, String messageId) {
        HermodMessage message = parse(payload);
        URI uri = toUri(message.url());
        try {
            restClient.post()
                    .uri(uri)
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Idempotency-Key", messageId)
                    .body(toBytes(message.body()))
                    .retrieve()
                    .toBodilessEntity();
        }
        catch (ResourceAccessException e) { // conexion rechazada, timeout, DNS...
            throw new ServiceUnavailableException("Sin respuesta de " + uri + ": " + e.getMessage(), e);
        }
        catch (RestClientResponseException e) {
            String error = "HTTP " + e.getStatusCode().value() + " de " + uri;
            if (isRetryable(e.getStatusCode())) {
                throw new ServiceUnavailableException(error, e);
            }
            throw new MessageRejectedException(error, e);
        }
    }

    private static boolean isRetryable(HttpStatusCode status) {
        return status.is5xxServerError() || status.value() == 408 || status.value() == 429;
    }

    private HermodMessage parse(String payload) {
        try {
            HermodMessage message = payload == null ? null : jsonMapper.readValue(payload, HermodMessage.class);
            if (message == null || message.url() == null || message.body() == null) {
                throw new MessageRejectedException("Faltan los campos url o body", null);
            }
            return message;
        }
        catch (JacksonException e) {
            throw new MessageRejectedException("JSON invalido: " + e.getOriginalMessage(), e);
        }
    }

    private static URI toUri(String url) {
        try {
            URI uri = URI.create(url);
            if (uri.getHost() != null
                    && ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))) {
                return uri;
            }
        }
        catch (IllegalArgumentException e) {
            throw new MessageRejectedException("URL invalida: " + url, e);
        }
        throw new MessageRejectedException("URL invalida: " + url, null);
    }

    /** Admite el body como objeto JSON o como texto que ya contiene el JSON. */
    private byte[] toBytes(JsonNode body) {
        return body.isString()
                ? body.stringValue().getBytes(StandardCharsets.UTF_8)
                : jsonMapper.writeValueAsBytes(body);
    }
}
