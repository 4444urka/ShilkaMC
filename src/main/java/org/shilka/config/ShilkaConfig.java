package org.shilka.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Конфигурация сервера ShilkaMC
 * Поддерживает настройки многопоточности, оптимизаций и параметров сервера
 */
public class ShilkaConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(ShilkaConfig.class);
    private static final String CONFIG_FILE = "shilka.yml";

    // Сетевые настройки
    private String serverHost = "0.0.0.0";
    private int serverPort = 25565;
    private boolean onlineMode = false;

    // Многопоточность - оптимизировано для i5-1235U (2P + 8E ядер)
    private int tickThreads = 6;
    private int chunkThreads = 4;
    private int entityThreads = 4;
    private int asyncSchedulerThreads = 2;

    // Настройки мира
    private int viewDistance = 10;
    private int simulationDistance = 8;
    private int chunkLoadThreads = 4;

    // Оптимизации (как в PaperMC)
    private boolean useOptimizedEntityTick = true;
    private boolean useAsyncChunkLoading = true;
    private boolean useEntityActivationRange = true;
    private int entityActivationRangeAnimals = 32;
    private int entityActivationRangeMonsters = 32;
    private int entityActivationRangeMisc = 16;

    // Hoppers оптимизация
    private boolean hopperOptimization = true;
    private int hopperTransferCooldown = 8;

    // Редстоун оптимизация
    private boolean redstoneOptimization = true;

    // Anti-lag настройки
    private int maxEntityCollisions = 8;
    private boolean spawnLimits = true;
    private int spawnLimitMonsters = 70;
    private int spawnLimitAnimals = 10;
    private int spawnLimitWaterAnimals = 5;

    // Tick rate настройки
    private int tickRate = 20;
    private int autosaveInterval = 6000; // тиков (5 минут)

    public void load() {
        Path configPath = Path.of(CONFIG_FILE);

        if (!Files.exists(configPath)) {
            LOGGER.info("Конфигурация не найдена, создаю файл по умолчанию: {}", CONFIG_FILE);
            save();
            return;
        }

        try (InputStream input = Files.newInputStream(configPath)) {
            Yaml yaml = new Yaml();
            Map<String, Object> data = yaml.load(input);

            if (data == null) {
                LOGGER.warn("Пустой файл конфигурации, используются значения по умолчанию");
                return;
            }

            loadFromMap(data);
            LOGGER.info("Конфигурация загружена из {}", CONFIG_FILE);

        } catch (IOException e) {
            LOGGER.error("Ошибка загрузки конфигурации: {}", e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadFromMap(Map<String, Object> data) {
        // Сетевые настройки
        Map<String, Object> network = (Map<String, Object>) data.getOrDefault("network", Map.of());
        this.serverHost = (String) network.getOrDefault("host", serverHost);
        this.serverPort = (int) network.getOrDefault("port", serverPort);
        this.onlineMode = (boolean) network.getOrDefault("online-mode", onlineMode);

        // Многопоточность
        Map<String, Object> threading = (Map<String, Object>) data.getOrDefault("threading", Map.of());
        this.tickThreads = (int) threading.getOrDefault("tick-threads", tickThreads);
        this.chunkThreads = (int) threading.getOrDefault("chunk-threads", chunkThreads);
        this.entityThreads = (int) threading.getOrDefault("entity-threads", entityThreads);
        this.asyncSchedulerThreads = (int) threading.getOrDefault("async-scheduler-threads", asyncSchedulerThreads);

        // Мир
        Map<String, Object> world = (Map<String, Object>) data.getOrDefault("world", Map.of());
        this.viewDistance = (int) world.getOrDefault("view-distance", viewDistance);
        this.simulationDistance = (int) world.getOrDefault("simulation-distance", simulationDistance);
        this.chunkLoadThreads = (int) world.getOrDefault("chunk-load-threads", chunkLoadThreads);

        // Оптимизации
        Map<String, Object> optimizations = (Map<String, Object>) data.getOrDefault("optimizations", Map.of());
        this.useOptimizedEntityTick = (boolean) optimizations.getOrDefault("entity-tick", useOptimizedEntityTick);
        this.useAsyncChunkLoading = (boolean) optimizations.getOrDefault("async-chunk-loading", useAsyncChunkLoading);
        this.useEntityActivationRange = (boolean) optimizations.getOrDefault("entity-activation-range", useEntityActivationRange);

        Map<String, Object> activationRange = (Map<String, Object>) optimizations.getOrDefault("activation-ranges", Map.of());
        this.entityActivationRangeAnimals = (int) activationRange.getOrDefault("animals", entityActivationRangeAnimals);
        this.entityActivationRangeMonsters = (int) activationRange.getOrDefault("monsters", entityActivationRangeMonsters);
        this.entityActivationRangeMisc = (int) activationRange.getOrDefault("misc", entityActivationRangeMisc);

        Map<String, Object> hoppers = (Map<String, Object>) optimizations.getOrDefault("hoppers", Map.of());
        this.hopperOptimization = (boolean) hoppers.getOrDefault("enabled", hopperOptimization);
        this.hopperTransferCooldown = (int) hoppers.getOrDefault("transfer-cooldown", hopperTransferCooldown);

        this.redstoneOptimization = (boolean) optimizations.getOrDefault("redstone", redstoneOptimization);

        // Anti-lag
        Map<String, Object> antilag = (Map<String, Object>) data.getOrDefault("anti-lag", Map.of());
        this.maxEntityCollisions = (int) antilag.getOrDefault("max-entity-collisions", maxEntityCollisions);
        this.spawnLimits = (boolean) antilag.getOrDefault("spawn-limits-enabled", spawnLimits);

        Map<String, Object> spawnLimitsMap = (Map<String, Object>) antilag.getOrDefault("spawn-limits", Map.of());
        this.spawnLimitMonsters = (int) spawnLimitsMap.getOrDefault("monsters", spawnLimitMonsters);
        this.spawnLimitAnimals = (int) spawnLimitsMap.getOrDefault("animals", spawnLimitAnimals);
        this.spawnLimitWaterAnimals = (int) spawnLimitsMap.getOrDefault("water-animals", spawnLimitWaterAnimals);

        // Tick rate
        Map<String, Object> tick = (Map<String, Object>) data.getOrDefault("tick", Map.of());
        this.tickRate = (int) tick.getOrDefault("rate", tickRate);
        this.autosaveInterval = (int) tick.getOrDefault("autosave-interval", autosaveInterval);
    }

    public void save() {
        Map<String, Object> data = new LinkedHashMap<>();

        // Сетевые настройки
        Map<String, Object> network = new LinkedHashMap<>();
        network.put("host", serverHost);
        network.put("port", serverPort);
        network.put("online-mode", onlineMode);
        data.put("network", network);

        // Многопоточность
        Map<String, Object> threading = new LinkedHashMap<>();
        threading.put("tick-threads", tickThreads);
        threading.put("chunk-threads", chunkThreads);
        threading.put("entity-threads", entityThreads);
        threading.put("async-scheduler-threads", asyncSchedulerThreads);
        data.put("threading", threading);

        // Мир
        Map<String, Object> world = new LinkedHashMap<>();
        world.put("view-distance", viewDistance);
        world.put("simulation-distance", simulationDistance);
        world.put("chunk-load-threads", chunkLoadThreads);
        data.put("world", world);

        // Оптимизации
        Map<String, Object> optimizations = new LinkedHashMap<>();
        optimizations.put("entity-tick", useOptimizedEntityTick);
        optimizations.put("async-chunk-loading", useAsyncChunkLoading);
        optimizations.put("entity-activation-range", useEntityActivationRange);

        Map<String, Object> activationRange = new LinkedHashMap<>();
        activationRange.put("animals", entityActivationRangeAnimals);
        activationRange.put("monsters", entityActivationRangeMonsters);
        activationRange.put("misc", entityActivationRangeMisc);
        optimizations.put("activation-ranges", activationRange);

        Map<String, Object> hoppers = new LinkedHashMap<>();
        hoppers.put("enabled", hopperOptimization);
        hoppers.put("transfer-cooldown", hopperTransferCooldown);
        optimizations.put("hoppers", hoppers);

        optimizations.put("redstone", redstoneOptimization);
        data.put("optimizations", optimizations);

        // Anti-lag
        Map<String, Object> antilag = new LinkedHashMap<>();
        antilag.put("max-entity-collisions", maxEntityCollisions);
        antilag.put("spawn-limits-enabled", spawnLimits);

        Map<String, Object> spawnLimitsMap = new LinkedHashMap<>();
        spawnLimitsMap.put("monsters", spawnLimitMonsters);
        spawnLimitsMap.put("animals", spawnLimitAnimals);
        spawnLimitsMap.put("water-animals", spawnLimitWaterAnimals);
        antilag.put("spawn-limits", spawnLimitsMap);
        data.put("anti-lag", antilag);

        // Tick rate
        Map<String, Object> tick = new LinkedHashMap<>();
        tick.put("rate", tickRate);
        tick.put("autosave-interval", autosaveInterval);
        data.put("tick", tick);

        // Сохранение
        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        options.setPrettyFlow(true);
        options.setIndent(2);

        Yaml yaml = new Yaml(options);

        try (Writer writer = new FileWriter(CONFIG_FILE)) {
            writer.write("# ShilkaMC Server Configuration\n");
            writer.write("# Многопоточный сервер оптимизированный для многоядерных процессоров\n\n");
            yaml.dump(data, writer);
            LOGGER.info("Конфигурация сохранена в {}", CONFIG_FILE);
        } catch (IOException e) {
            LOGGER.error("Ошибка сохранения конфигурации: {}", e.getMessage());
        }
    }

    // Геттеры
    public String getServerHost() { return serverHost; }
    public int getServerPort() { return serverPort; }
    public boolean isOnlineMode() { return onlineMode; }

    public int getTickThreads() { return tickThreads; }
    public int getChunkThreads() { return chunkThreads; }
    public int getEntityThreads() { return entityThreads; }
    public int getAsyncSchedulerThreads() { return asyncSchedulerThreads; }

    public int getViewDistance() { return viewDistance; }
    public int getSimulationDistance() { return simulationDistance; }
    public int getChunkLoadThreads() { return chunkLoadThreads; }

    public boolean isUseOptimizedEntityTick() { return useOptimizedEntityTick; }
    public boolean isUseAsyncChunkLoading() { return useAsyncChunkLoading; }
    public boolean isUseEntityActivationRange() { return useEntityActivationRange; }
    public int getEntityActivationRangeAnimals() { return entityActivationRangeAnimals; }
    public int getEntityActivationRangeMonsters() { return entityActivationRangeMonsters; }
    public int getEntityActivationRangeMisc() { return entityActivationRangeMisc; }

    public boolean isHopperOptimization() { return hopperOptimization; }
    public int getHopperTransferCooldown() { return hopperTransferCooldown; }
    public boolean isRedstoneOptimization() { return redstoneOptimization; }

    public int getMaxEntityCollisions() { return maxEntityCollisions; }
    public boolean isSpawnLimits() { return spawnLimits; }
    public int getSpawnLimitMonsters() { return spawnLimitMonsters; }
    public int getSpawnLimitAnimals() { return spawnLimitAnimals; }
    public int getSpawnLimitWaterAnimals() { return spawnLimitWaterAnimals; }

    public int getTickRate() { return tickRate; }
    public int getAutosaveInterval() { return autosaveInterval; }
}
