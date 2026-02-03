package org.shilka.tick.region;

import net.minestom.server.coordinate.Point;
import net.minestom.server.entity.Entity;
import net.minestom.server.instance.Chunk;
import net.minestom.server.instance.Instance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Регион мира для параллельного тикинга (как в Folia)
 *
 * Каждый регион содержит группу чанков, которые тикаются вместе в одном потоке.
 * Это позволяет безопасно тикать разные регионы параллельно, избегая race conditions.
 *
 * Размер региона по умолчанию: 8x8 чанков (128x128 блоков)
 */
public class Region {

    private static final Logger LOGGER = LoggerFactory.getLogger(Region.class);

    /**
     * Размер региона в чанках (8x8 чанков = 128x128 блоков)
     * Соответствует размеру региона в Folia
     */
    public static final int REGION_SIZE = 8;

    /**
     * Размер региона в блоках
     */
    public static final int REGION_BLOCK_SIZE = REGION_SIZE * 16;

    private final int regionX;
    private final int regionZ;
    private final Instance instance;

    // Чанки в этом регионе (координаты чанка -> Chunk)
    private final Set<ChunkCoord> chunkCoords;
    private final ConcurrentHashMap<ChunkCoord, Chunk> loadedChunks;

    // Сущности в этом регионе
    private final Set<Entity> entities;

    // Блокировка для потокобезопасного доступа
    private final ReentrantReadWriteLock lock;

    // Статистика
    private final AtomicLong lastTickTime;
    private final AtomicLong lastTickDurationNanos;
    private final AtomicLong totalTicks;
    private final AtomicBoolean isActive;

    // Состояние
    private volatile boolean needsUnload = false;
    private volatile long lastAccessTime;

    public Region(int regionX, int regionZ, Instance instance) {
        this.regionX = regionX;
        this.regionZ = regionZ;
        this.instance = instance;

        this.chunkCoords = ConcurrentHashMap.newKeySet();
        this.loadedChunks = new ConcurrentHashMap<>();
        this.entities = ConcurrentHashMap.newKeySet();
        this.lock = new ReentrantReadWriteLock();

        this.lastTickTime = new AtomicLong(0);
        this.lastTickDurationNanos = new AtomicLong(0);
        this.totalTicks = new AtomicLong(0);
        this.isActive = new AtomicBoolean(true);

        this.lastAccessTime = System.currentTimeMillis();

        // Инициализируем координаты всех чанков в регионе
        initializeChunkCoords();
    }

    /**
     * Инициализация координат чанков в регионе
     */
    private void initializeChunkCoords() {
        int startChunkX = regionX * REGION_SIZE;
        int startChunkZ = regionZ * REGION_SIZE;

        for (int x = 0; x < REGION_SIZE; x++) {
            for (int z = 0; z < REGION_SIZE; z++) {
                chunkCoords.add(new ChunkCoord(startChunkX + x, startChunkZ + z));
            }
        }
    }

    /**
     * Выполнить тик региона
     * Этот метод вызывается из пула потоков регионального тикинга
     */
    public void tick(long currentTick) {
        if (!isActive.get() || needsUnload) {
            return;
        }

        long startTime = System.nanoTime();
        lastAccessTime = System.currentTimeMillis();

        lock.readLock().lock();
        try {
            // Тикаем все загруженные чанки
            for (Chunk chunk : loadedChunks.values()) {
                if (chunk != null && chunk.isLoaded()) {
                    tickChunk(chunk, currentTick);
                }
            }

            // Тикаем все сущности в регионе
            for (Entity entity : entities) {
                if (entity != null && !entity.isRemoved()) {
                    tickEntity(entity, currentTick);
                }
            }

        } catch (Exception e) {
            LOGGER.error("Ошибка тика региона [{}, {}]: {}", regionX, regionZ, e.getMessage(), e);
        } finally {
            lock.readLock().unlock();
        }

        long endTime = System.nanoTime();
        lastTickTime.set(currentTick);
        lastTickDurationNanos.set(endTime - startTime);
        totalTicks.incrementAndGet();
    }

    /**
     * Тик отдельного чанка
     */
    private void tickChunk(Chunk chunk, long currentTick) {
        // Minestom обрабатывает тики чанков внутренне,
        // но мы можем добавить дополнительную логику:
        // - Случайные тики блоков (рост растений и т.д.)
        // - Обновление блоков (редстоун, вода)
        // - Tick scheduled block updates

        // TODO: Реализовать random tick для блоков
        // TODO: Реализовать scheduled tick updates
    }

    /**
     * Тик отдельной сущности
     */
    private void tickEntity(Entity entity, long currentTick) {
        // Minestom обрабатывает тики сущностей внутренне
        // Мы можем добавить:
        // - Entity Activation Range проверки
        // - Оптимизации AI тиков
        // - Кастомную логику

        // TODO: Интеграция с EntityTickManager для activation range
    }

    // === Управление чанками ===

    /**
     * Добавить загруженный чанк в регион
     */
    public void addChunk(Chunk chunk) {
        if (chunk == null) return;

        ChunkCoord coord = new ChunkCoord(chunk.getChunkX(), chunk.getChunkZ());
        if (!chunkCoords.contains(coord)) {
            LOGGER.warn("Попытка добавить чанк [{}, {}] в регион [{}, {}], который ему не принадлежит",
                    chunk.getChunkX(), chunk.getChunkZ(), regionX, regionZ);
            return;
        }

        lock.writeLock().lock();
        try {
            loadedChunks.put(coord, chunk);
            lastAccessTime = System.currentTimeMillis();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Удалить чанк из региона
     */
    public void removeChunk(int chunkX, int chunkZ) {
        ChunkCoord coord = new ChunkCoord(chunkX, chunkZ);

        lock.writeLock().lock();
        try {
            loadedChunks.remove(coord);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Проверить, загружен ли чанк
     */
    public boolean isChunkLoaded(int chunkX, int chunkZ) {
        return loadedChunks.containsKey(new ChunkCoord(chunkX, chunkZ));
    }

    /**
     * Получить загруженный чанк
     */
    public Chunk getChunk(int chunkX, int chunkZ) {
        return loadedChunks.get(new ChunkCoord(chunkX, chunkZ));
    }

    // === Управление сущностями ===

    /**
     * Добавить сущность в регион
     */
    public void addEntity(Entity entity) {
        if (entity == null) return;

        lock.writeLock().lock();
        try {
            entities.add(entity);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Удалить сущность из региона
     */
    public void removeEntity(Entity entity) {
        if (entity == null) return;

        lock.writeLock().lock();
        try {
            entities.remove(entity);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Проверить, принадлежит ли позиция этому региону
     */
    public boolean containsPosition(Point position) {
        int posRegionX = (int) Math.floor(position.x() / REGION_BLOCK_SIZE);
        int posRegionZ = (int) Math.floor(position.z() / REGION_BLOCK_SIZE);
        return posRegionX == regionX && posRegionZ == regionZ;
    }

    /**
     * Проверить, принадлежит ли чанк этому региону
     */
    public boolean containsChunk(int chunkX, int chunkZ) {
        int chunkRegionX = Math.floorDiv(chunkX, REGION_SIZE);
        int chunkRegionZ = Math.floorDiv(chunkZ, REGION_SIZE);
        return chunkRegionX == regionX && chunkRegionZ == regionZ;
    }

    // === Статические утилиты ===

    /**
     * Получить координаты региона по позиции в мире
     */
    public static int[] getRegionCoords(Point position) {
        int regionX = (int) Math.floor(position.x() / REGION_BLOCK_SIZE);
        int regionZ = (int) Math.floor(position.z() / REGION_BLOCK_SIZE);
        return new int[]{regionX, regionZ};
    }

    /**
     * Получить координаты региона по координатам чанка
     */
    public static int[] getRegionCoordsFromChunk(int chunkX, int chunkZ) {
        int regionX = Math.floorDiv(chunkX, REGION_SIZE);
        int regionZ = Math.floorDiv(chunkZ, REGION_SIZE);
        return new int[]{regionX, regionZ};
    }

    /**
     * Создать уникальный ключ региона для хранения в Map
     */
    public static long getRegionKey(int regionX, int regionZ) {
        return ((long) regionX << 32) | (regionZ & 0xFFFFFFFFL);
    }

    // === Жизненный цикл ===

    /**
     * Деактивировать регион
     */
    public void deactivate() {
        isActive.set(false);
    }

    /**
     * Активировать регион
     */
    public void activate() {
        isActive.set(true);
        lastAccessTime = System.currentTimeMillis();
    }

    /**
     * Пометить регион для выгрузки
     */
    public void markForUnload() {
        needsUnload = true;
    }

    /**
     * Очистить регион
     */
    public void clear() {
        lock.writeLock().lock();
        try {
            loadedChunks.clear();
            entities.clear();
        } finally {
            lock.writeLock().unlock();
        }
    }

    // === Геттеры ===

    public int getRegionX() {
        return regionX;
    }

    public int getRegionZ() {
        return regionZ;
    }

    public Instance getInstance() {
        return instance;
    }

    public long getRegionKey() {
        return getRegionKey(regionX, regionZ);
    }

    public int getLoadedChunkCount() {
        return loadedChunks.size();
    }

    public int getEntityCount() {
        return entities.size();
    }

    public Collection<Chunk> getLoadedChunks() {
        return loadedChunks.values();
    }

    public Collection<Entity> getEntities() {
        return entities;
    }

    public boolean isActive() {
        return isActive.get();
    }

    public boolean needsUnload() {
        return needsUnload;
    }

    public long getLastTickTime() {
        return lastTickTime.get();
    }

    public long getLastTickDurationNanos() {
        return lastTickDurationNanos.get();
    }

    public double getLastTickDurationMs() {
        return lastTickDurationNanos.get() / 1_000_000.0;
    }

    public long getTotalTicks() {
        return totalTicks.get();
    }

    public long getLastAccessTime() {
        return lastAccessTime;
    }

    /**
     * Проверить, пустой ли регион (нет загруженных чанков и сущностей)
     */
    public boolean isEmpty() {
        return loadedChunks.isEmpty() && entities.isEmpty();
    }

    @Override
    public String toString() {
        return String.format("Region[%d, %d] (chunks=%d, entities=%d, active=%s)",
                regionX, regionZ, loadedChunks.size(), entities.size(), isActive.get());
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        Region region = (Region) obj;
        return regionX == region.regionX && regionZ == region.regionZ &&
                instance.equals(region.instance);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(getRegionKey()) ^ instance.hashCode();
    }

    /**
     * Координаты чанка (для использования в Set/Map)
     */
    public record ChunkCoord(int x, int z) {
        public long toLong() {
            return ((long) x << 32) | (z & 0xFFFFFFFFL);
        }

        public static ChunkCoord fromLong(long value) {
            return new ChunkCoord((int) (value >> 32), (int) value);
        }
    }
}
