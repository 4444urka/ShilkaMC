package org.shilka.chunk;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.minestom.server.MinecraftServer;
import net.minestom.server.coordinate.Pos;
import net.minestom.server.entity.Player;
import net.minestom.server.event.EventListener;
import net.minestom.server.event.player.PlayerMoveEvent;
import net.minestom.server.instance.Chunk;
import net.minestom.server.instance.Instance;
import net.minestom.server.instance.InstanceContainer;
import org.shilka.config.ShilkaConfig;
import org.shilka.thread.ThreadPoolManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Планировщик асинхронных операций с чанками для ShilkaMC
 *
 * Обеспечивает:
 * - Асинхронную загрузку чанков
 * - Асинхронную генерацию чанков
 * - Асинхронное сохранение чанков
 * - Приоритетную загрузку чанков вокруг игроков
 * - Выгрузку неиспользуемых чанков
 *
 * Оптимизирован для гибридных CPU (i5-1235U):
 * - Использует E-ядра для фоновой генерации
 * - P-ядра для срочной загрузки при телепортации
 */
public class ChunkTaskScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        ChunkTaskScheduler.class
    );

    private static ChunkTaskScheduler instance;

    private final ShilkaConfig config;
    private final ThreadPoolManager threadPoolManager;

    // Очереди задач с приоритетами
    private final PriorityBlockingQueue<ChunkTask> loadQueue;
    private final PriorityBlockingQueue<ChunkTask> generateQueue;
    private final BlockingQueue<ChunkTask> saveQueue;

    // Отслеживание активных задач
    private final ConcurrentHashMap<
        ChunkKey,
        CompletableFuture<Chunk>
    > pendingLoads;
    private final ConcurrentHashMap<
        ChunkKey,
        CompletableFuture<Chunk>
    > pendingGenerations;

    // Настройки
    private final int viewDistance;
    private final int maxConcurrentLoads;
    private final int maxConcurrentGenerations;
    private final int maxConcurrentSaves;
    private final long chunkUnloadDelayMs;

    // Таймеры выгрузки чанков
    private final ConcurrentHashMap<ChunkKey, Long> chunkLastAccessTime;

    // Статистика
    private final AtomicLong totalChunksLoaded = new AtomicLong(0);
    private final AtomicLong totalChunksGenerated = new AtomicLong(0);
    private final AtomicLong totalChunksSaved = new AtomicLong(0);
    private final AtomicInteger currentLoading = new AtomicInteger(0);
    private final AtomicInteger currentGenerating = new AtomicInteger(0);

    // Состояние
    private volatile boolean running = false;
    private ScheduledFuture<?> processorTask;
    private ScheduledFuture<?> unloadTask;

    public ChunkTaskScheduler(
        ShilkaConfig config,
        ThreadPoolManager threadPoolManager
    ) {
        this.config = config;
        this.threadPoolManager = threadPoolManager;
        instance = this;

        // Настройки из конфигурации
        this.viewDistance = config.getViewDistance();
        this.maxConcurrentLoads = config.getChunkLoadThreads();
        this.maxConcurrentGenerations = config.getChunkThreads();
        this.maxConcurrentSaves = 2;
        this.chunkUnloadDelayMs = 30_000; // 30 секунд

        // Инициализация очередей
        this.loadQueue = new PriorityBlockingQueue<>(
            100,
            ChunkTask.PRIORITY_COMPARATOR
        );
        this.generateQueue = new PriorityBlockingQueue<>(
            100,
            ChunkTask.PRIORITY_COMPARATOR
        );
        this.saveQueue = new LinkedBlockingQueue<>();

        // Инициализация отслеживания
        this.pendingLoads = new ConcurrentHashMap<>();
        this.pendingGenerations = new ConcurrentHashMap<>();
        this.chunkLastAccessTime = new ConcurrentHashMap<>();

        LOGGER.info("ChunkTaskScheduler создан");
        LOGGER.info("  View distance: {}", viewDistance);
        LOGGER.info("  Max concurrent loads: {}", maxConcurrentLoads);
        LOGGER.info(
            "  Max concurrent generations: {}",
            maxConcurrentGenerations
        );
    }

    /**
     * Запуск планировщика (вызывать после MinecraftServer.init())
     */
    public void start() {
        if (running) {
            LOGGER.warn("ChunkTaskScheduler уже запущен!");
            return;
        }

        running = true;

        // Регистрация обработчиков событий (только после MinecraftServer.init())
        registerEventHandlers();

        // Запуск обработчика очередей
        processorTask = threadPoolManager.scheduleAtFixedRate(
            this::processQueues,
            0,
            50,
            TimeUnit.MILLISECONDS // Каждые 50ms (каждый тик)
        );

        // Запуск задачи выгрузки чанков
        unloadTask = threadPoolManager.scheduleAtFixedRate(
            this::processUnloads,
            10,
            10,
            TimeUnit.SECONDS
        );

        LOGGER.info("ChunkTaskScheduler запущен");
    }

    /**
     * Остановка планировщика
     */
    public void shutdown() {
        if (!running) return;

        running = false;

        if (processorTask != null) {
            processorTask.cancel(false);
        }
        if (unloadTask != null) {
            unloadTask.cancel(false);
        }

        // Сохраняем все ожидающие чанки
        while (!saveQueue.isEmpty()) {
            ChunkTask task = saveQueue.poll();
            if (task != null) {
                processSaveTask(task);
            }
        }

        // Очищаем очереди
        loadQueue.clear();
        generateQueue.clear();
        pendingLoads.clear();
        pendingGenerations.clear();

        LOGGER.info("ChunkTaskScheduler остановлен");
    }

    // === Асинхронные операции ===

    /**
     * Запланировать загрузку чанка
     */
    public CompletableFuture<Chunk> scheduleLoad(
        Instance instance,
        int chunkX,
        int chunkZ,
        ChunkPriority priority
    ) {
        ChunkKey key = new ChunkKey(instance, chunkX, chunkZ);

        // Проверяем, уже ли загружен чанк
        Chunk existing = instance.getChunk(chunkX, chunkZ);
        if (existing != null) {
            updateAccessTime(key);
            return CompletableFuture.completedFuture(existing);
        }

        // Проверяем, уже ли в процессе загрузки
        CompletableFuture<Chunk> pending = pendingLoads.get(key);
        if (pending != null) {
            return pending;
        }

        // Создаём новую задачу
        CompletableFuture<Chunk> future = new CompletableFuture<>();
        ChunkTask task = new ChunkTask(
            ChunkTaskType.LOAD,
            instance,
            chunkX,
            chunkZ,
            priority,
            future
        );

        pendingLoads.put(key, future);
        loadQueue.offer(task);

        LOGGER.trace(
            "Запланирована загрузка чанка [{}, {}] с приоритетом {}",
            chunkX,
            chunkZ,
            priority
        );

        return future;
    }

    /**
     * Запланировать генерацию чанка
     */
    public CompletableFuture<Chunk> scheduleGeneration(
        Instance instance,
        int chunkX,
        int chunkZ,
        ChunkPriority priority
    ) {
        ChunkKey key = new ChunkKey(instance, chunkX, chunkZ);

        // Проверяем, уже ли в процессе генерации
        CompletableFuture<Chunk> pending = pendingGenerations.get(key);
        if (pending != null) {
            return pending;
        }

        // Создаём новую задачу
        CompletableFuture<Chunk> future = new CompletableFuture<>();
        ChunkTask task = new ChunkTask(
            ChunkTaskType.GENERATE,
            instance,
            chunkX,
            chunkZ,
            priority,
            future
        );

        pendingGenerations.put(key, future);
        generateQueue.offer(task);

        LOGGER.trace(
            "Запланирована генерация чанка [{}, {}] с приоритетом {}",
            chunkX,
            chunkZ,
            priority
        );

        return future;
    }

    /**
     * Запланировать сохранение чанка
     */
    public void scheduleSave(Instance instance, int chunkX, int chunkZ) {
        ChunkTask task = new ChunkTask(
            ChunkTaskType.SAVE,
            instance,
            chunkX,
            chunkZ,
            ChunkPriority.LOW,
            null
        );
        saveQueue.offer(task);

        LOGGER.trace("Запланировано сохранение чанка [{}, {}]", chunkX, chunkZ);
    }

    /**
     * Загрузить чанки вокруг игрока
     */
    public void loadChunksAroundPlayer(Player player, int radius) {
        Instance instance = player.getInstance();
        if (instance == null) return;

        Pos pos = player.getPosition();
        int centerChunkX = pos.chunkX();
        int centerChunkZ = pos.chunkZ();

        // Загружаем чанки по спирали от центра (ближние первыми)
        List<int[]> chunks = getSpiralChunkCoords(
            centerChunkX,
            centerChunkZ,
            radius
        );

        for (int[] coords : chunks) {
            int chunkX = coords[0];
            int chunkZ = coords[1];

            // Рассчитываем приоритет по расстоянию
            int distance = Math.max(
                Math.abs(chunkX - centerChunkX),
                Math.abs(chunkZ - centerChunkZ)
            );
            ChunkPriority priority =
                distance <= 2
                    ? ChunkPriority.URGENT
                    : distance <= 5
                        ? ChunkPriority.HIGH
                        : ChunkPriority.NORMAL;

            scheduleLoad(instance, chunkX, chunkZ, priority);
        }
    }

    /**
     * Получить координаты чанков по спирали
     */
    private List<int[]> getSpiralChunkCoords(
        int centerX,
        int centerZ,
        int radius
    ) {
        List<int[]> coords = new ArrayList<>();
        coords.add(new int[] { centerX, centerZ });

        for (int r = 1; r <= radius; r++) {
            // Top edge
            for (int x = centerX - r; x <= centerX + r; x++) {
                coords.add(new int[] { x, centerZ - r });
            }
            // Right edge
            for (int z = centerZ - r + 1; z <= centerZ + r; z++) {
                coords.add(new int[] { centerX + r, z });
            }
            // Bottom edge
            for (int x = centerX + r - 1; x >= centerX - r; x--) {
                coords.add(new int[] { x, centerZ + r });
            }
            // Left edge
            for (int z = centerZ + r - 1; z >= centerZ - r + 1; z--) {
                coords.add(new int[] { centerX - r, z });
            }
        }

        return coords;
    }

    // === Обработка очередей ===

    /**
     * Обработка всех очередей задач
     */
    private void processQueues() {
        if (!running) return;

        // Обрабатываем задачи загрузки
        while (
            currentLoading.get() < maxConcurrentLoads && !loadQueue.isEmpty()
        ) {
            ChunkTask task = loadQueue.poll();
            if (task != null) {
                currentLoading.incrementAndGet();
                threadPoolManager.submitChunk(() -> processLoadTask(task));
            }
        }

        // Обрабатываем задачи генерации
        while (
            currentGenerating.get() < maxConcurrentGenerations &&
            !generateQueue.isEmpty()
        ) {
            ChunkTask task = generateQueue.poll();
            if (task != null) {
                currentGenerating.incrementAndGet();
                threadPoolManager.submitChunk(() -> processGenerateTask(task));
            }
        }

        // Обрабатываем задачи сохранения (низкий приоритет)
        int saves = 0;
        while (saves < maxConcurrentSaves && !saveQueue.isEmpty()) {
            ChunkTask task = saveQueue.poll();
            if (task != null) {
                threadPoolManager.submitAsync(() -> processSaveTask(task));
                saves++;
            }
        }
    }

    /**
     * Обработка задачи загрузки
     */
    private void processLoadTask(ChunkTask task) {
        ChunkKey key = new ChunkKey(task.instance, task.chunkX, task.chunkZ);

        try {
            // Пытаемся загрузить чанк через Minestom
            Chunk chunk = task.instance
                .loadChunk(task.chunkX, task.chunkZ)
                .join();

            if (chunk != null) {
                totalChunksLoaded.incrementAndGet();
                updateAccessTime(key);

                if (task.future != null) {
                    task.future.complete(chunk);
                }

                LOGGER.trace(
                    "Чанк [{}, {}] загружен",
                    task.chunkX,
                    task.chunkZ
                );
            } else {
                // Чанк не существует - нужна генерация
                CompletableFuture<Chunk> genFuture = scheduleGeneration(
                    task.instance,
                    task.chunkX,
                    task.chunkZ,
                    task.priority
                );

                if (task.future != null) {
                    genFuture.whenComplete((chunk1, throwable) -> {
                        if (throwable != null) {
                            task.future.completeExceptionally(throwable);
                        } else {
                            task.future.complete(chunk1);
                        }
                    });
                }
            }
        } catch (Exception e) {
            LOGGER.error(
                "Ошибка загрузки чанка [{}, {}]: {}",
                task.chunkX,
                task.chunkZ,
                e.getMessage()
            );
            if (task.future != null) {
                task.future.completeExceptionally(e);
            }
        } finally {
            pendingLoads.remove(key);
            currentLoading.decrementAndGet();
        }
    }

    /**
     * Обработка задачи генерации
     */
    private void processGenerateTask(ChunkTask task) {
        ChunkKey key = new ChunkKey(task.instance, task.chunkX, task.chunkZ);

        try {
            // Генерируем чанк через Minestom
            Chunk chunk = task.instance
                .loadChunk(task.chunkX, task.chunkZ)
                .join();

            if (chunk != null) {
                totalChunksGenerated.incrementAndGet();
                updateAccessTime(key);

                if (task.future != null) {
                    task.future.complete(chunk);
                }

                LOGGER.trace(
                    "Чанк [{}, {}] сгенерирован",
                    task.chunkX,
                    task.chunkZ
                );
            } else {
                if (task.future != null) {
                    task.future.completeExceptionally(
                        new RuntimeException("Не удалось сгенерировать чанк")
                    );
                }
            }
        } catch (Exception e) {
            LOGGER.error(
                "Ошибка генерации чанка [{}, {}]: {}",
                task.chunkX,
                task.chunkZ,
                e.getMessage()
            );
            if (task.future != null) {
                task.future.completeExceptionally(e);
            }
        } finally {
            pendingGenerations.remove(key);
            currentGenerating.decrementAndGet();
        }
    }

    /**
     * Обработка задачи сохранения
     */
    private void processSaveTask(ChunkTask task) {
        try {
            Chunk chunk = task.instance.getChunk(task.chunkX, task.chunkZ);
            if (
                chunk != null &&
                task.instance instanceof InstanceContainer container
            ) {
                container.saveChunkToStorage(chunk);
                totalChunksSaved.incrementAndGet();

                LOGGER.trace(
                    "Чанк [{}, {}] сохранён",
                    task.chunkX,
                    task.chunkZ
                );
            }
        } catch (Exception e) {
            LOGGER.error(
                "Ошибка сохранения чанка [{}, {}]: {}",
                task.chunkX,
                task.chunkZ,
                e.getMessage()
            );
        }
    }

    // === Выгрузка чанков ===

    /**
     * Обновить время последнего доступа к чанку
     */
    private void updateAccessTime(ChunkKey key) {
        chunkLastAccessTime.put(key, System.currentTimeMillis());
    }

    /**
     * Обработка выгрузки неиспользуемых чанков
     */
    private void processUnloads() {
        if (!running) return;

        long now = System.currentTimeMillis();
        List<ChunkKey> toUnload = new ArrayList<>();

        for (var entry : chunkLastAccessTime.entrySet()) {
            ChunkKey key = entry.getKey();
            long lastAccess = entry.getValue();

            if (now - lastAccess > chunkUnloadDelayMs) {
                // Проверяем, нет ли рядом игроков
                if (!hasNearbyPlayers(key)) {
                    toUnload.add(key);
                }
            }
        }

        for (ChunkKey key : toUnload) {
            unloadChunk(key);
        }

        if (!toUnload.isEmpty()) {
            LOGGER.debug("Выгружено {} неиспользуемых чанков", toUnload.size());
        }
    }

    /**
     * Проверить, есть ли игроки рядом с чанком
     */
    private boolean hasNearbyPlayers(ChunkKey key) {
        Instance instance = key.instance;
        int chunkX = key.chunkX;
        int chunkZ = key.chunkZ;

        for (Player player : instance.getPlayers()) {
            Pos pos = player.getPosition();
            int playerChunkX = pos.chunkX();
            int playerChunkZ = pos.chunkZ();

            int distance = Math.max(
                Math.abs(chunkX - playerChunkX),
                Math.abs(chunkZ - playerChunkZ)
            );
            if (distance <= viewDistance + 2) {
                return true;
            }
        }

        return false;
    }

    /**
     * Выгрузить чанк
     */
    private void unloadChunk(ChunkKey key) {
        chunkLastAccessTime.remove(key);

        Instance instance = key.instance;
        Chunk chunk = instance.getChunk(key.chunkX, key.chunkZ);

        if (chunk != null) {
            // Сохраняем перед выгрузкой
            scheduleSave(instance, key.chunkX, key.chunkZ);

            // Выгружаем
            instance.unloadChunk(key.chunkX, key.chunkZ);

            LOGGER.trace("Чанк [{}, {}] выгружен", key.chunkX, key.chunkZ);
        }
    }

    // === Обработчики событий ===

    private void registerEventHandlers() {
        var globalHandler = MinecraftServer.getGlobalEventHandler();

        // Обновляем время доступа при движении игрока
        globalHandler.addListener(
            EventListener.of(PlayerMoveEvent.class, event -> {
                Player player = event.getPlayer();
                Instance instance = player.getInstance();
                if (instance == null) return;

                Pos newPos = event.getNewPosition();
                int chunkX = newPos.chunkX();
                int chunkZ = newPos.chunkZ();

                // Обновляем время доступа для чанков вокруг игрока
                for (int dx = -2; dx <= 2; dx++) {
                    for (int dz = -2; dz <= 2; dz++) {
                        ChunkKey key = new ChunkKey(
                            instance,
                            chunkX + dx,
                            chunkZ + dz
                        );
                        updateAccessTime(key);
                    }
                }
            })
        );
    }

    // === Статистика ===

    /**
     * Получить статистику
     */
    public ChunkStats getStats() {
        return new ChunkStats(
            totalChunksLoaded.get(),
            totalChunksGenerated.get(),
            totalChunksSaved.get(),
            loadQueue.size(),
            generateQueue.size(),
            saveQueue.size(),
            currentLoading.get(),
            currentGenerating.get()
        );
    }

    public static ChunkTaskScheduler getInstance() {
        return instance;
    }

    // === Вложенные классы ===

    /**
     * Приоритет задачи
     */
    public enum ChunkPriority {
        URGENT(0), // Телепортация, спавн игрока
        HIGH(1), // Ближние чанки игрока
        NORMAL(2), // Обычная загрузка
        LOW(3); // Фоновая загрузка

        public final int value;

        ChunkPriority(int value) {
            this.value = value;
        }
    }

    /**
     * Тип задачи
     */
    public enum ChunkTaskType {
        LOAD,
        GENERATE,
        SAVE,
    }

    /**
     * Задача для чанка
     */
    public static class ChunkTask {

        public static final Comparator<ChunkTask> PRIORITY_COMPARATOR =
            Comparator.comparingInt((ChunkTask t) ->
                t.priority.value
            ).thenComparingLong(t -> t.createdAt);

        public final ChunkTaskType type;
        public final Instance instance;
        public final int chunkX;
        public final int chunkZ;
        public final ChunkPriority priority;
        public final CompletableFuture<Chunk> future;
        public final long createdAt;

        public ChunkTask(
            ChunkTaskType type,
            Instance instance,
            int chunkX,
            int chunkZ,
            ChunkPriority priority,
            CompletableFuture<Chunk> future
        ) {
            this.type = type;
            this.instance = instance;
            this.chunkX = chunkX;
            this.chunkZ = chunkZ;
            this.priority = priority;
            this.future = future;
            this.createdAt = System.nanoTime();
        }
    }

    /**
     * Ключ чанка для Map
     */
    public record ChunkKey(Instance instance, int chunkX, int chunkZ) {
        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ChunkKey chunkKey = (ChunkKey) o;
            return (
                chunkX == chunkKey.chunkX &&
                chunkZ == chunkKey.chunkZ &&
                instance.equals(chunkKey.instance)
            );
        }

        @Override
        public int hashCode() {
            return Objects.hash(instance, chunkX, chunkZ);
        }
    }

    /**
     * Статистика чанков
     */
    public record ChunkStats(
        long totalLoaded,
        long totalGenerated,
        long totalSaved,
        int pendingLoads,
        int pendingGenerations,
        int pendingSaves,
        int currentlyLoading,
        int currentlyGenerating
    ) {}
}
