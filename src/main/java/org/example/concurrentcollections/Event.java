package org.example.concurrentcollections;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Модель события для многопоточной системы обработки.
 * Может использоваться для логирования, уведомлений и т.п.
 */
public class Event {

    public enum Type {
        USER_ACTION,
        SYSTEM_NOTIFICATION,
        ERROR
    }

    private final String id;
    private final Type type;
    private final String payload;
    private final Instant timestamp;

    public Event(Type type, String payload) {
        this.id = UUID.randomUUID().toString();
        this.type = type;
        this.payload = payload;
        this.timestamp = Instant.now();
    }

    public String getId() {
        return id;
    }

    public Type getType() {
        return type;
    }

    public String getPayload() {
        return payload;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return "Event{" +
                "id='" + id + '\'' +
                ", type=" + type +
                ", payload='" + payload + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Event event = (Event) o;
        return Objects.equals(id, event.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }
}
