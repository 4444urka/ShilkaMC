package org.shilka.thread;

import org.shilka.config.ShilkaConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Централизованный менеджер пулов потоков для ShilkaMC
 * Оптимизирован для гибридных процессоров (i5-1235U: 2P + 8E ядер)
 *
 * Стратегия распределения:
 * - P-ядра (высокая производительность): критичные задачи (main tick, network, player actions)
 * - E-ядра (энергоэффективные): фоновые задачи (chunk loading, entity AI, world gen)
 */
public class ThreadPoolManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(ThreadPoolManager.class);

    private static ThreadPoolManager instance;

    // Пулы потоков для разных типов задач
    private final ExecutorService criticalPool;      // Критичные задачи (P-ядра)
    private final ExecutorService regionTickPool;    // Тикинг регионов
    private final ExecutorService entityPool;        // Обработка сущностей
    private final ExecutorService chunkPool;         // Загрузка/генерация чанков
    private final ExecutorService asyncPool;         // Общие асинхронные задачи
    private final ScheduledExecutorService scheduledPool; // Отложенные задачи

    // ForkJoinPool для work-stealing (отлично для гибридных CPU)
    private final ForkJoinPool workStealingPool;

    private final ShilkaConfig config;
    private volatile boolean shutdown = false;

    public ThreadPoolManager(ShilkaConfig config) {
        this.config = config;
        instance = this;

        LOGGER.info("Инициализация ThreadPoolManager для гибридного CPU");
        LOGGER.info("  Потоки для тиков: {}", config.getTickThreads());
        LOGGER.info("  Потоки для чанков: {}", config.getChunkThreads());
        LOGGER.info("  Потоки для сущностей: {}", config.getEntityThreads());
        LOGGER.info("  Асинхронные потоки: {}", config.getAsyncSchedulerThreads());

        // Критичные задачи - высокий приоритет (для P-ядер)
        this.criticalPool = createThreadPool(
                2, // Минимум для критичных задач
                "ShilkaMC-Critical",
                Thread.MAX_PRIORITY
        );

        // Пул для тикинга регионов - основная нагрузка
        this.regionTickPool = createThreadPool(
                config.getTickThreads(),
                "ShilkaMC-RegionTick",
                Thread.NORM_PRIORITY + 2
        );

        // Пул для сущностей
        this.entityPool = createThreadPool(
                config.getEntityThreads(),
                "ShilkaMC-Entity",
                Thread.NORM_PRIORITY + 1
        );

        // Пул для чанков - можно использовать E-ядра
        this.chunkPool = createThreadPool(
                config.getChunkThreads(),
                "ShilkaMC-Chunk",
                Thread.NORM_PRIORITY
        );

        // Общий асинхронный пул
        this.asyncPool = createThreadPool(
                config.getAsyncSchedulerThreads(),
                "ShilkaMC-Async",
                Thread.NORM_PRIORITY - 1
        );

        // Scheduled пул для отложенных задач
        this.scheduledPool = Executors.newScheduledThreadPool(
                2,
                new ShilkaThreadFactory("ShilkaMC-Scheduled", Thread.NORM_PRIORITY)
        );

        // Work-stealing пул - автоматически балансирует нагрузку между ядрами
        this.workStealingPool = new ForkJoinPool(
                config.getTickThreads() + config.getChunkThreads(),
                new ShilkaForkJoinThreadFactory(),
                (t, e) -> LOGGER.error("Ошибка в ForkJoinPool: {}", e.getMessage(), e),
                true // asyncMode - лучше для задач без результата
        );

        LOGGER.info("ThreadPoolManager инициализирован");
    }

    /**
     * Создание пула потоков с кастомной фабрикой
     */
    private ExecutorService createThreadPool(int threads, String name, int priority) {
        return new ThreadPoolExecutor(
                threads,
                threads,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10000), // Ограниченная очередь
                new ShilkaThreadFactory(name, priority),
                new ThreadPoolExecutor.CallerRunsPolicy() // При переполнении выполняем в вызывающем потоке
        );
    }

    // === Методы для выполнения задач ===

    /**
     * Выполнение критичной задачи (player actions, network packets)
     */
    public Future<?> submitCritical(Runnable task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return criticalPool.submit(wrapTask(task, "critical"));
    }

    public <T> Future<T> submitCritical(Callable<T> task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return criticalPool.submit(wrapTask(task, "critical"));
    }

    /**
     * Выполнение задачи тикинга региона
     */
    public Future<?> submitRegionTick(Runnable task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return regionTickPool.submit(wrapTask(task, "region-tick"));
    }

    /**
     * Выполнение задачи обработки сущности
     */
    public Future<?> submitEntity(Runnable task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return entityPool.submit(wrapTask(task, "entity"));
    }

    /**
     * Выполнение задачи работы с чанками
     */
    public Future<?> submitChunk(Runnable task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return chunkPool.submit(wrapTask(task, "chunk"));
    }

    public <T> Future<T> submitChunk(Callable<T> task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return chunkPool.submit(wrapTask(task, "chunk"));
    }

    /**
     * Выполнение общей асинхронной задачи
     */
    public Future<?> submitAsync(Runnable task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return asyncPool.submit(wrapTask(task, "async"));
    }

    public <T> Future<T> submitAsync(Callable<T> task) {
        if (shutdown) return CompletableFuture.completedFuture(null);
        return asyncPool.submit(wrapTask(task, "async"));
    }

    /**
     * Планирование отложенной задачи
     */
    public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
        if (shutdown) return null;
        return scheduledPool.schedule(wrapTask(task, "scheduled"), delay, unit);
    }

    /**
     * Планирование периодической задачи
     */
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable task, long initialDelay, long period, TimeUnit unit) {
        if (shutdown) return null;
        return scheduledPool.scheduleAtFixedRate(wrapTask(task, "scheduled-periodic"), initialDelay, period, unit);
    }

    /**
     * Выполнение задачи в work-stealing пуле (для задач с подзадачами)
     */
    public void submitWorkStealing(Runnable task) {
        if (shutdown) return;
        workStealingPool.execute(wrapTask(task, "work-stealing"));
    }

    public <T> ForkJoinTask<T> submitWorkStealing(ForkJoinTask<T> task) {
        if (shutdown) return null;
        return workStealingPool.submit(task);
    }

    /**
     * Выполнение множества задач параллельно и ожидание завершения
     */
    public void executeAllAndWait(java.util.List<Runnable> tasks, ExecutorService pool, long timeoutMs) {
        if (shutdown || tasks.isEmpty()) return;

        CountDownLatch latch = new CountDownLatch(tasks.size());

        for (Runnable task : tasks) {
            pool.submit(() -> {
                try {
                    task.run();
                } finally {
                    latch.countDown();
                }
            });
        }

        try {
            if (!latch.await(timeoutMs, TimeUnit.MILLISECONDS)) {
                LOGGER.warn("Не все задачи завершились за {} ms", timeoutMs);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Ожидание задач прервано");
        }
    }

    // === Обёртки для обработки исключений ===

    private Runnable wrapTask(Runnable task, String poolName) {
        return () -> {
            try {
                task.run();
            } catch (Exception e) {
                LOGGER.error("Ошибка в задаче пула {}: {}", poolName, e.getMessage(), e);
            }
        };
    }

    private <T> Callable<T> wrapTask(Callable<T> task, String poolName) {
        return () -> {
            try {
                return task.call();
            } catch (Exception e) {
                LOGGER.error("Ошибка в задаче пула {}: {}", poolName, e.getMessage(), e);
                throw e;
            }
        };
    }

    // === Статистика и мониторинг ===

    public PoolStats getPoolStats(String poolName) {
        ExecutorService pool = switch (poolName.toLowerCase()) {
            case "critical" -> criticalPool;
            case "region", "regiontick" -> regionTickPool;
            case "entity" -> entityPool;
            case "chunk" -> chunkPool;
            case "async" -> asyncPool;
            default -> null;
        };

        if (pool instanceof ThreadPoolExecutor tpe) {
            return new PoolStats(
                    tpe.getPoolSize(),
                    tpe.getActiveCount(),
                    tpe.getQueue().size(),
                    tpe.getCompletedTaskCount()
            );
        }

        return null;
    }

    public record PoolStats(
            int poolSize,
            int activeThreads,
            int queuedTasks,
            long completedTasks
    ) {}

    // === Геттеры для прямого доступа ===

    public ExecutorService getCriticalPool() {
        return criticalPool;
    }

    public ExecutorService getRegionTickPool() {
        return regionTickPool;
    }

    public ExecutorService getEntityPool() {
        return entityPool;
    }

    public ExecutorService getChunkPool() {
        return chunkPool;
    }

    public ExecutorService getAsyncPool() {
        return asyncPool;
    }

    public ScheduledExecutorService getScheduledPool() {
        return scheduledPool;
    }

    public ForkJoinPool getWorkStealingPool() {
        return workStealingPool;
    }

    // === Жизненный цикл ===

    /**
     * Остановка всех пулов потоков
     */
    public void shutdown() {
        if (shutdown) return;
        shutdown = true;

        LOGGER.info("Остановка ThreadPoolManager...");

        // Останавливаем все пулы
        shutdownPool(criticalPool, "Critical");
        shutdownPool(regionTickPool, "RegionTick");
        shutdownPool(entityPool, "Entity");
        shutdownPool(chunkPool, "Chunk");
        shutdownPool(asyncPool, "Async");
        shutdownPool(scheduledPool, "Scheduled");
        shutdownPool(workStealingPool, "WorkStealing");

        LOGGER.info("ThreadPoolManager остановлен");
    }

    private void shutdownPool(ExecutorService pool, String name) {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("Пул {} не завершился вовремя, принудительная остановка", name);
                pool.shutdownNow();
                if (!pool.awaitTermination(2, TimeUnit.SECONDS)) {
                    LOGGER.error("Пул {} не удалось остановить", name);
                }
            }
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public static ThreadPoolManager getInstance() {
        return instance;
    }

    // === Фабрики потоков ===

    /**
     * Кастомная фабрика потоков с именованием и приоритетами
     */
    private static class ShilkaThreadFactory implements ThreadFactory {
        private final AtomicInteger counter = new AtomicInteger(0);
        private final String namePrefix;
        private final int priority;

        public ShilkaThreadFactory(String namePrefix, int priority) {
            this.namePrefix = namePrefix;
            this.priority = priority;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, namePrefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            thread.setPriority(priority);
            thread.setUncaughtExceptionHandler((t, e) ->
                    LoggerFactory.getLogger(ThreadPoolManager.class)
                            .error("Необработанное исключение в потоке {}: {}", t.getName(), e.getMessage(), e)
            );
            return thread;
        }
    }

    /**
     * Фабрика потоков для ForkJoinPool
     */
    private static class ShilkaForkJoinThreadFactory implements ForkJoinPool.ForkJoinWorkerThreadFactory {
        private final AtomicInteger counter = new AtomicInteger(0);

        @Override
        public ForkJoinWorkerThread newThread(ForkJoinPool pool) {
            ForkJoinWorkerThread thread = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
            thread.setName("ShilkaMC-ForkJoin-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}
