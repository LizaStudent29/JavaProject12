package org.example.concurrentcollections;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Демонстрация многопоточной системы событий на основе потокобезопасных коллекций.
 *
 * Здесь имитируются несколько продюсеров (источников событий), которые публикуют события
 * в очередь. Несколько потоков-потребителей обрабатывают эти события и обновляют статистику.
 */
public class DemoApp {

    public static void main(String[] args) throws InterruptedException {
        int consumers = 4;
        int producers = 3;
        int eventsPerProducer = 20;

        EventProcessingSystem system = new EventProcessingSystem(consumers);
        system.registerListener(new ConsoleLoggingListener());
        system.start();

        ExecutorService producerPool = Executors.newFixedThreadPool(producers);
        Random random = new Random();

        for (int i = 0; i < producers; i++) {
            final int producerId = i;
            producerPool.submit(() -> {
                for (int j = 0; j < eventsPerProducer; j++) {
                    Event.Type type = switch (random.nextInt(3)) {
                        case 0 -> Event.Type.USER_ACTION;
                        case 1 -> Event.Type.SYSTEM_NOTIFICATION;
                        default -> Event.Type.ERROR;
                    };
                    String payload = "Producer " + producerId + ", event " + j;
                    Event event = new Event(type, payload);
                    system.publishEvent(event);

                    try {
                        TimeUnit.MILLISECONDS.sleep(100 + random.nextInt(200));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            });
        }

        producerPool.shutdown();
        producerPool.awaitTermination(10, TimeUnit.SECONDS);

        // даём системе время дообработать очередь
        TimeUnit.SECONDS.sleep(2);
        system.stop();

        Map<Event.Type, Long> stats = system.getStatsSnapshot();
        System.out.println("=== Итоговая статистика по типам событий ===");
        stats.forEach((type, count) ->
                System.out.println(type + " = " + count)
        );
    }
}
