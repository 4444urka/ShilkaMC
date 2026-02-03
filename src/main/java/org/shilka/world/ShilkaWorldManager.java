package org.shilka.world;

import net.minestom.server.MinecraftServer;
import net.minestom.server.coordinate.Pos;
import net.minestom.server.instance.Instance;
import net.minestom.server.instance.InstanceContainer;
import net.minestom.server.instance.InstanceManager;
import net.minestom.server.instance.LightingChunk;
import org.shilka.config.ShilkaConfig;
import org.shilka.world.generator.FlatWorldGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Менеджер миров ShilkaMC
 * Управляет инстансами миров с поддержкой многопоточной загрузки чанков
 */
public class ShilkaWorldManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(ShilkaWorldManager.class);

    private final ShilkaConfig config;
    private final Map<String, InstanceContainer> worlds;
    private final ExecutorService chunkLoadExecutor;

    private InstanceContainer mainWorld;
    private Pos worldSpawn;

    public ShilkaWorldManager(ShilkaConfig config) {
        this.config = config;
        this.worlds = new ConcurrentHashMap<>();
        this.chunkLoadExecutor = Executors.newFixedThreadPool(
                config.getChunkLoadThreads(),
                r -> {
                    Thread thread = new Thread(r, "ShilkaMC-ChunkLoader");
                    thread.setDaemon(true);
                    return thread;
                }
        );
        this.worldSpawn = new Pos(0, 42, 0);
    }

    /**
     * Инициализация менеджера миров
     */
    public void initialize(InstanceContainer defaultInstance) {
        LOGGER.info("Инициализация менеджера миров...");

        this.mainWorld = defaultInstance;
        worlds.put("world", defaultInstance);

        // Предварительная загрузка чанков вокруг спавна
        preloadSpawnChunks();

        LOGGER.info("Менеджер миров инициализирован. Загружено миров: {}", worlds.size());
    }

    /**
     * Предварительная загрузка чанков вокруг точки спавна
     */
    private void preloadSpawnChunks() {
        int radius = Math.min(config.getViewDistance(), 4); // Ограничиваем радиус предзагрузки
        int spawnChunkX = (int) Math.floor(worldSpawn.x() / 16.0);
        int spawnChunkZ = (int) Math.floor(worldSpawn.z() / 16.0);

        LOGGER.info("Предзагрузка чанков вокруг спавна (радиус: {})", radius);

        int totalChunks = (2 * radius + 1) * (2 * radius + 1);
        int[] loaded = {0};

        for (int x = spawnChunkX - radius; x <= spawnChunkX + radius; x++) {
            for (int z = spawnChunkZ - radius; z <= spawnChunkZ + radius; z++) {
                final int chunkX = x;
                final int chunkZ = z;

                chunkLoadExecutor.submit(() -> {
                    try {
                        mainWorld.loadChunk(chunkX, chunkZ).join();
                        synchronized (loaded) {
                            loaded[0]++;
                            if (loaded[0] % 10 == 0 || loaded[0] == totalChunks) {
                                LOGGER.info("Загружено чанков: {}/{}", loaded[0], totalChunks);
                            }
                        }
                    } catch (Exception e) {
                        LOGGER.error("Ошибка загрузки чанка [{}, {}]: {}", chunkX, chunkZ, e.getMessage());
                    }
                });
            }
        }
    }

    /**
     * Создание нового мира
     */
    public InstanceContainer createWorld(String name) {
        if (worlds.containsKey(name)) {
            LOGGER.warn("Мир {} уже существует", name);
            return worlds.get(name);
        }

        InstanceManager instanceManager = MinecraftServer.getInstanceManager();
        InstanceContainer newWorld = instanceManager.createInstanceContainer();

        newWorld.setGenerator(new FlatWorldGenerator());
        newWorld.setChunkSupplier(LightingChunk::new);

        worlds.put(name, newWorld);
        LOGGER.info("Создан новый мир: {}", name);

        return newWorld;
    }

    /**
     * Получение мира по имени
     */
    public InstanceContainer getWorld(String name) {
        return worlds.get(name);
    }

    /**
     * Получение главного мира
     */
    public InstanceContainer getMainWorld() {
        return mainWorld;
    }

    /**
     * Получение всех миров
     */
    public Collection<InstanceContainer> getWorlds() {
        return worlds.values();
    }

    /**
     * Проверка существования мира
     */
    public boolean worldExists(String name) {
        return worlds.containsKey(name);
    }

    /**
     * Установка точки спавна мира
     */
    public void setWorldSpawn(Pos spawn) {
        this.worldSpawn = spawn;
    }

    /**
     * Получение точки спавна
     */
    public Pos getWorldSpawn() {
        return worldSpawn;
    }

    /**
     * Асинхронная загрузка чанка
     */
    public void loadChunkAsync(InstanceContainer world, int chunkX, int chunkZ) {
        chunkLoadExecutor.submit(() -> {
            try {
                world.loadChunk(chunkX, chunkZ).join();
            } catch (Exception e) {
                LOGGER.error("Ошибка асинхронной загрузки чанка [{}, {}]: {}", chunkX, chunkZ, e.getMessage());
            }
        });
    }

    /**
     * Выгрузка чанка
     */
    public void unloadChunk(InstanceContainer world, int chunkX, int chunkZ) {
        world.unloadChunk(chunkX, chunkZ);
    }

    /**
     * Сохранение всех миров
     */
    public void saveAllWorlds() {
        LOGGER.info("Сохранение всех миров...");
        for (Map.Entry<String, InstanceContainer> entry : worlds.entrySet()) {
            try {
                entry.getValue().saveChunksToStorage();
                LOGGER.info("Мир {} сохранён", entry.getKey());
            } catch (Exception e) {
                LOGGER.error("Ошибка сохранения мира {}: {}", entry.getKey(), e.getMessage());
            }
        }
    }

    /**
     * Завершение работы менеджера миров
     */
    public void shutdown() {
        LOGGER.info("Остановка менеджера миров...");

        // Сохраняем все миры
        saveAllWorlds();

        // Останавливаем загрузчик чанков
        chunkLoadExecutor.shutdown();
        try {
            if (!chunkLoadExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                chunkLoadExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            chunkLoadExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        LOGGER.info("Менеджер миров остановлен");
    }
}
