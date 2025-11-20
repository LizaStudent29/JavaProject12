package org.example.concurrentcollections;

import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * Многопоточная система обработки событий.
 *
 * Используются потокобезопасные коллекции:
 * - BlockingQueue<Event> (LinkedBlockingQueue) как очередь событий;
 * - ConcurrentHashMap и LongAdder для хранения статистики;
 * - CopyOnWriteArrayList для списка слушателей.
 *
 * Система может выступать основой для:
 * - системы уведомлений;
 * - логгирования событий;
 * - обработки действий пользователей в веб-приложении.
 */
public class EventProcessingSystem {

    private final BlockingQueue<Event> eventQueue = new LinkedBlockingQueue<>();
    private final Map<Event.Type, LongAdder> stats = new ConcurrentHashMap<>();
    private final List<EventListener> listeners = new CopyOnWriteArrayList<>();

    private final ExecutorService consumerPool;
    private volatile boolean running = false;

    public EventProcessingSystem(int consumerThreads) {
        this.consumerPool = Executors.newFixedThreadPool(consumerThreads);
        for (Event.Type type : Event.Type.values()) {
            stats.put(type, new LongAdder());
        }
    }

    /**
     * Запуск фоновых потоков-потребителей, которые забирают события из очереди и обрабатывают их.
     */
    public void start() {
        running = true;
        int poolSize = ((java.util.concurrent.ThreadPoolExecutor) consumerPool).getMaximumPoolSize();
        for (int i = 0; i < poolSize; i++) {
            consumerPool.submit(this::consumeLoop);
        }
    }

    private void consumeLoop() {
        String threadName = Thread.currentThread().getName();
        log("Старт обработчика событий в потоке " + threadName);
        while (running || !eventQueue.isEmpty()) {
            try {
                Event event = eventQueue.poll(500, TimeUnit.MILLISECONDS);
                if (event != null) {
                    // обновляем статистику
                    stats.get(event.getType()).increment();
                    // оповещаем слушателей
                    for (EventListener listener : listeners) {
                        listener.onEvent(event);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log("Ошибка при обработке события: " + e.getMessage());
            }
        }
        log("Остановка обработчика событий в потоке " + threadName);
    }

    /**
     * Публикация события в систему.
     */
    public void publishEvent(Event event) {
        if (!running) {
            throw new IllegalStateException("Система ещё не запущена");
        }
        eventQueue.offer(event);
    }

    /**
     * Регистрация слушателя.
     */
    public void registerListener(EventListener listener) {
        listeners.add(listener);
    }

    /**
     * Остановка системы и корректное завершение работы потоков.
     */
    public void stop() {
        running = false;
        consumerPool.shutdown();
        try {
            if (!consumerPool.awaitTermination(5, TimeUnit.SECONDS)) {
                consumerPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            consumerPool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Получение снимка статистики по типам событий.
     */
    public Map<Event.Type, Long> getStatsSnapshot() {
        Map<Event.Type, Long> snapshot = new ConcurrentHashMap<>();
        for (Map.Entry<Event.Type, LongAdder> e : stats.entrySet()) {
            snapshot.put(e.getKey(), e.getValue().sum());
        }
        return snapshot;
    }

    private void log(String message) {
        System.out.printf("[%s] %s%n", Thread.currentThread().getName(), message);
    }
}
