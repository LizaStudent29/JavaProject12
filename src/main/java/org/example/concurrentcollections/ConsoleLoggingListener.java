package org.example.concurrentcollections;

/**
 * Простой слушатель, который выводит события в консоль.
 */
public class ConsoleLoggingListener implements EventListener {

    @Override
    public void onEvent(Event event) {
        System.out.printf("[%s] Обработано событие: %s%n",
                Thread.currentThread().getName(),
                event);
    }
}
