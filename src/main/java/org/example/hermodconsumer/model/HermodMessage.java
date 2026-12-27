package org.example.hermodconsumer.model;

import tools.jackson.databind.JsonNode;

public record HermodMessage(String url, JsonNode body) {
}
