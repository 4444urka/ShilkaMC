package org.shilka.tick.region;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import net.minestom.server.MinecraftServer;
import net.minestom.server.entity.Entity;
import net.minestom.server.entity.Player;
import net.minestom.server.event.EventListener;
import net.minestom.server.event.instance.InstanceChunkLoadEvent;
import net.minestom.server.event.instance.InstanceChunkUnloadEvent;
import net.minestom.server.event.player.PlayerMoveEvent;
import net.minestom.server.instance.Chunk;
import net.minestom.server.instance.Instance;
import org.shilka.config.ShilkaConfig;
import org.shilka.thread.ThreadPoolManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Региональный планировщик тиков для ShilkaMC (как в Folia)
 *
 * Основная идея: мир делится на регионы (8x8 чанков), каждый регион тикается
 * в отдельном потоке. Это позволяет параллельно обрабатывать разные части мира.
 *
 * Преимущества для i5-1235U:
 * - Использует все доступные ядра (2P + 8E)
 * - Work-stealing балансирует нагрузку между ядрами
 * - Изоляция регионов предотвращает race conditions
 */
public class RegionalTickScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        RegionalTickScheduler.class
    );

    /**
     * Целевое время тика в наносекундах (50ms = 20 TPS)
     */
    private static final long TARGET_TICK_NANOS = 50_000_000L;

    /**
     * Максимальное время тика перед предупреждением (100ms)
     */
    private static final long WARN_TICK_NANOS = 100_000_000L;

    private final ShilkaConfig config;
    private final ThreadPoolManager threadPoolManager;

    // Регионы по мирам: Instance -> (RegionKey -> Region)
    private final ConcurrentHashMap<
        Instance,
        ConcurrentHashMap<Long, Region>
    > regionsByInstance;

    // Активные регионы (содержат игроков или недавно были активны)
    private final Set<Region> activeRegions;

    // Главный планировщик тиков
    private final ScheduledExecutorService mainScheduler;

    // Состояние
    private final AtomicBoolean running;
    private final AtomicLong currentTick;
    private final AtomicLong lastTickStartTime;

    // Метрики
    private volatile double currentTPS;
    private volatile long lastTickDurationNanos;
    private final long[] tickDurations;
    private int tickDurationIndex;

    // Настройки
    private final int maxRegionsPerTick;
    private final long regionUnloadDelayMs;

    public RegionalTickScheduler(
        ShilkaConfig config,
        ThreadPoolManager threadPoolManager
    ) {
        this.config = config;
        this.threadPoolManager = threadPoolManager;

        this.regionsByInstance = new ConcurrentHashMap<>();
        this.activeRegions = ConcurrentHashMap.newKeySet();

        this.mainScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "ShilkaMC-RegionalTick-Main");
            thread.setPriority(Thread.MAX_PRIORITY);
            return thread;
        });

        this.running = new AtomicBoolean(false);
        this.currentTick = new AtomicLong(0);
        this.lastTickStartTime = new AtomicLong(System.nanoTime());

        this.tickDurations = new long[100];
        this.tickDurationIndex = 0;
        this.currentTPS = 20.0;

        // Настройки
        this.maxRegionsPerTick = config.getTickThreads() * 4; // Запас для параллелизма
        this.regionUnloadDelayMs = 30_000; // 30 секунд до выгрузки неактивного региона

        LOGGER.info(
            "RegionalTickScheduler создан с {} потоками",
            config.getTickThreads()
        );
    }

    /**
     * Запуск планировщика (вызывать после MinecraftServer.init())
     */
    public void start() {
        if (running.getAndSet(true)) {
            LOGGER.warn("RegionalTickScheduler уже запущен!");
            return;
        }

        LOGGER.info("Запуск RegionalTickScheduler...");

        // Регистрация обработчиков событий (только после MinecraftServer.init())
        registerEventHandlers();

        // Запуск главного цикла тиков
        mainScheduler.scheduleAtFixedRate(
            this::tick,
            0,
            TARGET_TICK_NANOS,
            TimeUnit.NANOSECONDS
        );

        // Запуск задачи очистки неактивных регионов
        threadPoolManager.scheduleAtFixedRate(
            this::cleanupInactiveRegions,
            60,
            60,
            TimeUnit.SECONDS
        );

        LOGGER.info("RegionalTickScheduler запущен");
    }

    /**
     * Главный метод тика
     */
    private void tick() {
        long tickStart = System.nanoTime();
        long tick = currentTick.incrementAndGet();
        lastTickStartTime.set(tickStart);

        try {
            // Собираем активные регионы для тика
            List<Region> regionsToTick = collectActiveRegions();

            if (regionsToTick.isEmpty()) {
                // Нет активных регионов - быстрый выход
                updateMetrics(tickStart);
                return;
            }

            // Распределяем регионы между потоками
            tickRegionsParallel(regionsToTick, tick);
        } catch (Exception e) {
            LOGGER.error(
                "Критическая ошибка в тике {}: {}",
                tick,
                e.getMessage(),
                e
            );
        }

        updateMetrics(tickStart);
    }

    /**
     * Собрать активные регионы для тикинга
     */
    private List<Region> collectActiveRegions() {
        List<Region> regions = new ArrayList<>();

        // Добавляем все активные регионы
        for (Region region : activeRegions) {
            if (region.isActive() && !region.needsUnload()) {
                regions.add(region);
            }
        }

        // Сортируем по приоритету (регионы с игроками первыми)
        regions.sort((r1, r2) -> {
            // Считаем игроков в регионах
            long players1 = r1
                .getEntities()
                .stream()
                .filter(e -> e instanceof Player)
                .count();
            long players2 = r2
                .getEntities()
                .stream()
                .filter(e -> e instanceof Player)
                .count();
            return Long.compare(players2, players1); // Больше игроков = выше приоритет
        });

        // Ограничиваем количество регионов за тик
        if (regions.size() > maxRegionsPerTick) {
            return regions.subList(0, maxRegionsPerTick);
        }

        return regions;
    }

    /**
     * Параллельный тик регионов
     */
    private void tickRegionsParallel(List<Region> regions, long tick) {
        if (regions.size() == 1) {
            // Один регион - тикаем в текущем потоке
            regions.get(0).tick(tick);
            return;
        }

        // Несколько регионов - распределяем по потокам
        CountDownLatch latch = new CountDownLatch(regions.size());

        for (Region region : regions) {
            threadPoolManager.submitRegionTick(() -> {
                try {
                    region.tick(tick);
                } catch (Exception e) {
                    LOGGER.error(
                        "Ошибка тика региона {}: {}",
                        region,
                        e.getMessage(),
                        e
                    );
                } finally {
                    latch.countDown();
                }
            });
        }

        // Ожидаем завершения всех регионов с таймаутом
        try {
            long remainingNanos =
                TARGET_TICK_NANOS -
                (System.nanoTime() - lastTickStartTime.get());
            if (remainingNanos > 0) {
                if (!latch.await(remainingNanos, TimeUnit.NANOSECONDS)) {
                    LOGGER.warn(
                        "Не все регионы завершились вовремя на тике {}",
                        tick
                    );
                }
            } else {
                // Времени нет, но всё равно ждём немного
                latch.await(10, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Ожидание тика прервано");
        }
    }

    /**
     * Обновление метрик производительности
     */
    private void updateMetrics(long tickStart) {
        long tickEnd = System.nanoTime();
        lastTickDurationNanos = tickEnd - tickStart;

        tickDurations[tickDurationIndex] = lastTickDurationNanos;
        tickDurationIndex = (tickDurationIndex + 1) % tickDurations.length;

        // Расчёт TPS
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
            currentTPS = Math.min(
                20.0,
                1_000_000_000.0 / Math.max(avgTickTime, TARGET_TICK_NANOS)
            );
        }

        // Предупреждение о медленном тике
        if (lastTickDurationNanos > WARN_TICK_NANOS) {
            LOGGER.warn(
                "Тик {} занял {:.2f}ms (>{:.0f}ms)",
                currentTick.get(),
                lastTickDurationNanos / 1_000_000.0,
                WARN_TICK_NANOS / 1_000_000.0
            );
        }
    }

    // === Управление регионами ===

    /**
     * Получить или создать регион для чанка
     */
    public Region getOrCreateRegion(Instance instance, int chunkX, int chunkZ) {
        int[] regionCoords = Region.getRegionCoordsFromChunk(chunkX, chunkZ);
        long regionKey = Region.getRegionKey(regionCoords[0], regionCoords[1]);

        ConcurrentHashMap<Long, Region> instanceRegions =
            regionsByInstance.computeIfAbsent(instance, k ->
                new ConcurrentHashMap<>()
            );

        return instanceRegions.computeIfAbsent(regionKey, k -> {
            Region region = new Region(
                regionCoords[0],
                regionCoords[1],
                instance
            );
            LOGGER.debug(
                "Создан новый регион [{}, {}] для {}",
                regionCoords[0],
                regionCoords[1],
                instance
            );
            return region;
        });
    }

    /**
     * Получить регион для позиции
     */
    public Region getRegion(Instance instance, double x, double z) {
        int chunkX = (int) Math.floor(x / 16);
        int chunkZ = (int) Math.floor(z / 16);
        return getOrCreateRegion(instance, chunkX, chunkZ);
    }

    /**
     * Активировать регион (когда игрок входит)
     */
    public void activateRegion(Region region) {
        if (region == null) return;

        region.activate();
        activeRegions.add(region);
        LOGGER.debug("Регион {} активирован", region);
    }

    /**
     * Деактивировать регион (когда игрок уходит)
     */
    public void deactivateRegion(Region region) {
        if (region == null) return;

        // Проверяем, остались ли игроки
        boolean hasPlayers = region
            .getEntities()
            .stream()
            .anyMatch(e -> e instanceof Player);

        if (!hasPlayers) {
            region.deactivate();
            // Не удаляем сразу из activeRegions - дадим время на выгрузку
            LOGGER.debug("Регион {} деактивирован", region);
        }
    }

    /**
     * Очистка неактивных регионов
     */
    private void cleanupInactiveRegions() {
        long now = System.currentTimeMillis();
        List<Region> toRemove = new ArrayList<>();

        for (Region region : activeRegions) {
            if (!region.isActive() && region.isEmpty()) {
                long inactiveTime = now - region.getLastAccessTime();
                if (inactiveTime > regionUnloadDelayMs) {
                    toRemove.add(region);
                }
            }
        }

        for (Region region : toRemove) {
            activeRegions.remove(region);
            region.markForUnload();
            region.clear();
            LOGGER.debug(
                "Регион {} выгружен (неактивен {} сек)",
                region,
                (now - region.getLastAccessTime()) / 1000
            );
        }

        if (!toRemove.isEmpty()) {
            LOGGER.info("Очищено {} неактивных регионов", toRemove.size());
        }
    }

    // === Обработчики событий ===

    private void registerEventHandlers() {
        var globalHandler = MinecraftServer.getGlobalEventHandler();

        // Обработка загрузки чанка
        globalHandler.addListener(
            EventListener.of(InstanceChunkLoadEvent.class, event -> {
                Chunk chunk = event.getChunk();
                Instance instance = event.getInstance();

                Region region = getOrCreateRegion(
                    instance,
                    chunk.getChunkX(),
                    chunk.getChunkZ()
                );
                region.addChunk(chunk);

                // Активируем регион если рядом есть игроки
                activateRegionIfNeeded(region, instance);
            })
        );

        // Обработка выгрузки чанка
        globalHandler.addListener(
            EventListener.of(InstanceChunkUnloadEvent.class, event -> {
                Chunk chunk = event.getChunk();
                Instance instance = event.getInstance();

                int[] regionCoords = Region.getRegionCoordsFromChunk(
                    chunk.getChunkX(),
                    chunk.getChunkZ()
                );
                long regionKey = Region.getRegionKey(
                    regionCoords[0],
                    regionCoords[1]
                );

                ConcurrentHashMap<Long, Region> instanceRegions =
                    regionsByInstance.get(instance);
                if (instanceRegions != null) {
                    Region region = instanceRegions.get(regionKey);
                    if (region != null) {
                        region.removeChunk(
                            chunk.getChunkX(),
                            chunk.getChunkZ()
                        );
                    }
                }
            })
        );

        // Обработка движения игрока (для активации регионов)
        globalHandler.addListener(
            EventListener.of(PlayerMoveEvent.class, event -> {
                Player player = event.getPlayer();
                Instance instance = player.getInstance();

                if (instance == null) return;

                // Проверяем, сменился ли регион
                Region newRegion = getRegion(
                    instance,
                    event.getNewPosition().x(),
                    event.getNewPosition().z()
                );
                Region oldRegion = getRegion(
                    instance,
                    player.getPosition().x(),
                    player.getPosition().z()
                );

                if (!newRegion.equals(oldRegion)) {
                    // Игрок перешёл в новый регион
                    activateRegion(newRegion);
                    newRegion.addEntity(player);

                    oldRegion.removeEntity(player);
                    deactivateRegion(oldRegion);
                }
            })
        );
    }

    /**
     * Активировать регион если рядом есть игроки
     */
    private void activateRegionIfNeeded(Region region, Instance instance) {
        for (Player player : instance.getPlayers()) {
            if (region.containsPosition(player.getPosition())) {
                activateRegion(region);
                region.addEntity(player);
                return;
            }
        }
    }

    // === Добавление сущности в регион ===

    /**
     * Зарегистрировать сущность в соответствующем регионе
     */
    public void registerEntity(Entity entity, Instance instance) {
        if (entity == null || instance == null) return;

        Region region = getRegion(
            instance,
            entity.getPosition().x(),
            entity.getPosition().z()
        );
        region.addEntity(entity);

        if (entity instanceof Player) {
            activateRegion(region);
        }
    }

    /**
     * Удалить сущность из региона
     */
    public void unregisterEntity(Entity entity, Instance instance) {
        if (entity == null || instance == null) return;

        Region region = getRegion(
            instance,
            entity.getPosition().x(),
            entity.getPosition().z()
        );
        region.removeEntity(entity);

        if (entity instanceof Player) {
            deactivateRegion(region);
        }
    }

    // === Жизненный цикл ===

    /**
     * Остановка планировщика
     */
    public void shutdown() {
        if (!running.getAndSet(false)) {
            return;
        }

        LOGGER.info("Остановка RegionalTickScheduler...");

        mainScheduler.shutdown();
        try {
            if (!mainScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                mainScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            mainScheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // Очищаем все регионы
        for (var instanceRegions : regionsByInstance.values()) {
            for (Region region : instanceRegions.values()) {
                region.clear();
            }
            instanceRegions.clear();
        }
        regionsByInstance.clear();
        activeRegions.clear();

        LOGGER.info("RegionalTickScheduler остановлен");
    }

    // === Геттеры ===

    public double getCurrentTPS() {
        return currentTPS;
    }

    public long getCurrentTick() {
        return currentTick.get();
    }

    public long getLastTickDurationNanos() {
        return lastTickDurationNanos;
    }

    public double getLastTickDurationMs() {
        return lastTickDurationNanos / 1_000_000.0;
    }

    public int getActiveRegionCount() {
        return activeRegions.size();
    }

    public int getTotalRegionCount() {
        return regionsByInstance
            .values()
            .stream()
            .mapToInt(ConcurrentHashMap::size)
            .sum();
    }

    public boolean isRunning() {
        return running.get();
    }

    public Collection<Region> getActiveRegions() {
        return Collections.unmodifiableCollection(activeRegions);
    }

    /**
     * Получить статистику регионов
     */
    public RegionStats getStats() {
        int totalRegions = 0;
        int activeRegions = this.activeRegions.size();
        int totalChunks = 0;
        int totalEntities = 0;

        for (var instanceRegions : regionsByInstance.values()) {
            for (Region region : instanceRegions.values()) {
                totalRegions++;
                totalChunks += region.getLoadedChunkCount();
                totalEntities += region.getEntityCount();
            }
        }

        return new RegionStats(
            totalRegions,
            activeRegions,
            totalChunks,
            totalEntities,
            currentTPS
        );
    }

    public record RegionStats(
        int totalRegions,
        int activeRegions,
        int totalChunks,
        int totalEntities,
        double tps
    ) {}
}
