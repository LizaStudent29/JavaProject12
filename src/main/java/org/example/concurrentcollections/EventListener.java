package org.example.concurrentcollections;

/**
 * Интерфейс слушателя событий.
 */
public interface EventListener {
    void onEvent(Event event);
}
