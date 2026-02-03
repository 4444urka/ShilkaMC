package org.shilka.tick;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Многопоточный планировщик тиков для ShilkaMC
 * Распределяет работу между несколькими потоками для оптимального использования CPU
 */
public class ThreadedTickScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(ThreadedTickScheduler.class);

    private static final long TICK_TIME_NANOS = 50_000_000L; // 50ms = 20 TPS

    private final int threadCount;
    private final ExecutorService tickExecutor;
    private final ScheduledExecutorService mainScheduler;
    private final List<TickableTask> tickableTasks;

    private final AtomicBoolean running;
    private final AtomicLong currentTick;
    private final AtomicLong lastTickTime;

    // Метрики производительности
    private volatile double currentTPS;
    private volatile long lastTickDuration;
    private final long[] tickDurations;
    private int tickDurationIndex;

    public ThreadedTickScheduler(int threadCount) {
        this.threadCount = threadCount;
        this.tickExecutor = Executors.newFixedThreadPool(threadCount, new TickThreadFactory());
        this.mainScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "ShilkaMC-MainTick");
            thread.setPriority(Thread.MAX_PRIORITY);
            return thread;
        });
        this.tickableTasks = new CopyOnWriteArrayList<>();
        this.running = new AtomicBoolean(false);
        this.currentTick = new AtomicLong(0);
        this.lastTickTime = new AtomicLong(System.nanoTime());
        this.tickDurations = new long[100];
        this.tickDurationIndex = 0;
        this.currentTPS = 20.0;
    }

    /**
     * Запуск планировщика тиков
     */
    public void start() {
        if (running.getAndSet(true)) {
            LOGGER.warn("ThreadedTickScheduler уже запущен!");
            return;
        }

        LOGGER.info("Запуск многопоточного планировщика с {} потоками", threadCount);

        mainScheduler.scheduleAtFixedRate(
                this::tick,
                0,
                TICK_TIME_NANOS,
                TimeUnit.NANOSECONDS
        );
    }

    /**
     * Основной метод тика
     */
    private void tick() {
        long tickStart = System.nanoTime();
        long tick = currentTick.incrementAndGet();

        try {
            // Распределяем задачи между потоками
            List<Future<?>> futures = new ArrayList<>();

            for (TickableTask task : tickableTasks) {
                if (task.shouldTick(tick)) {
                    futures.add(tickExecutor.submit(() -> {
                        try {
                            task.tick(tick);
                        } catch (Exception e) {
                            LOGGER.error("Ошибка в задаче {}: {}", task.getName(), e.getMessage(), e);
                        }
                    }));
                }
            }

            // Ждём завершения всех задач (с таймаутом)
            long remainingTime = TICK_TIME_NANOS - (System.nanoTime() - tickStart);
            for (Future<?> future : futures) {
                try {
                    if (remainingTime > 0) {
                        future.get(remainingTime, TimeUnit.NANOSECONDS);
                        remainingTime = TICK_TIME_NANOS - (System.nanoTime() - tickStart);
                    } else {
                        // Времени нет, но проверим завершилась ли задача
                        if (!future.isDone()) {
                            LOGGER.warn("Тик {} превысил лимит времени", tick);
                        }
                    }
                } catch (TimeoutException e) {
                    LOGGER.warn("Задача не завершилась вовремя на тике {}", tick);
                } catch (Exception e) {
                    LOGGER.error("Ошибка при ожидании задачи: {}", e.getMessage());
                }
            }

        } catch (Exception e) {
            LOGGER.error("Критическая ошибка в тике {}: {}", tick, e.getMessage(), e);
        }

        // Обновляем метрики
        long tickEnd = System.nanoTime();
        lastTickDuration = tickEnd - tickStart;
        lastTickTime.set(tickEnd);

        tickDurations[tickDurationIndex] = lastTickDuration;
        tickDurationIndex = (tickDurationIndex + 1) % tickDurations.length;

        updateTPS();
    }

    /**
     * Обновление расчёта TPS
     */
    private void updateTPS() {
        long totalDuration = 0;
        int count = 0;

        for (long duration : tickDurations) {
            if (duration > 0) {
                totalDuration += duration;
                count++;
            }
        }

        if (count > 0) {
            double avgTickTime = (double) totalDuration / count;
            // TPS = сколько тиков можем сделать за секунду
            // Если тик длится меньше 50ms, TPS = 20
            // Если тик длится больше 50ms, TPS падает
            currentTPS = Math.min(20.0, 1_000_000_000.0 / Math.max(avgTickTime, TICK_TIME_NANOS));
        }
    }

    /**
     * Регистрация задачи для выполнения в тиках
     */
    public void registerTask(TickableTask task) {
        tickableTasks.add(task);
        LOGGER.debug("Зарегистрирована задача: {}", task.getName());
    }

    /**
     * Удаление задачи
     */
    public void unregisterTask(TickableTask task) {
        tickableTasks.remove(task);
        LOGGER.debug("Удалена задача: {}", task.getName());
    }

    /**
     * Асинхронное выполнение задачи
     */
    public Future<?> runAsync(Runnable task) {
        return tickExecutor.submit(task);
    }

    /**
     * Асинхронное выполнение задачи с результатом
     */
    public <T> Future<T> runAsync(Callable<T> task) {
        return tickExecutor.submit(task);
    }

    /**
     * Остановка планировщика
     */
    public void shutdown() {
        if (!running.getAndSet(false)) {
            return;
        }

        LOGGER.info("Остановка ThreadedTickScheduler...");

        mainScheduler.shutdown();
        tickExecutor.shutdown();

        try {
            if (!mainScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                mainScheduler.shutdownNow();
            }
            if (!tickExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                tickExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            mainScheduler.shutdownNow();
            tickExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        LOGGER.info("ThreadedTickScheduler остановлен");
    }

    // Геттеры для метрик

    public double getCurrentTPS() {
        return currentTPS;
    }

    public long getCurrentTick() {
        return currentTick.get();
    }

    public long getLastTickDuration() {
        return lastTickDuration;
    }

    public double getLastTickDurationMs() {
        return lastTickDuration / 1_000_000.0;
    }

    public boolean isRunning() {
        return running.get();
    }

    public int getThreadCount() {
        return threadCount;
    }

    /**
     * Фабрика потоков для тиковых задач
     */
    private static class TickThreadFactory implements ThreadFactory {
        private int counter = 0;

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, "ShilkaMC-Tick-" + counter++);
            thread.setDaemon(true);
            thread.setPriority(Thread.NORM_PRIORITY + 1);
            return thread;
        }
    }
}
