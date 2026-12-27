package org.example.hermodconsumer.error;

/** JSON invalido o peticion rechazada (4xx): reintentar no lo arregla. */
public class MessageRejectedException extends RuntimeException {

    public MessageRejectedException(String message, Throwable cause) {
        super(message, cause);
    }
}
