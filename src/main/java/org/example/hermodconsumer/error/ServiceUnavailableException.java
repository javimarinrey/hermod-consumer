package org.example.hermodconsumer.error;

/** El servicio no responde o esta caido: merece la pena reintentar. */
public class ServiceUnavailableException extends RuntimeException {

    public ServiceUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
