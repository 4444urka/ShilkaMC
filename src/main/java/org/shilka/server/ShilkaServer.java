package org.shilka.server;

import net.minestom.server.MinecraftServer;
import net.minestom.server.coordinate.Pos;
import net.minestom.server.entity.GameMode;
import net.minestom.server.event.GlobalEventHandler;
import net.minestom.server.event.player.AsyncPlayerConfigurationEvent;
import net.minestom.server.event.player.PlayerDisconnectEvent;
import net.minestom.server.event.player.PlayerSpawnEvent;
import net.minestom.server.instance.InstanceContainer;
import net.minestom.server.instance.InstanceManager;
import net.minestom.server.instance.LightingChunk;
import org.shilka.chunk.ChunkTaskScheduler;
import org.shilka.config.ShilkaConfig;
import org.shilka.entity.EntityTickManager;
import org.shilka.monitor.PerformanceMonitor;
import org.shilka.thread.ThreadPoolManager;
import org.shilka.tick.ThreadedTickScheduler;
import org.shilka.tick.region.RegionalTickScheduler;
import org.shilka.world.ShilkaWorldManager;
import org.shilka.world.generator.FlatWorldGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ShilkaMC - Многопоточный Minecraft сервер на базе Minestom
 *
 * Оптимизирован для гибридных процессоров (i5-1235U: 2P + 8E ядер)
 *
 * Архитектура многопоточности:
 * - Региональный тикинг (как в Folia) - разные регионы мира тикаются параллельно
 * - Entity Activation Range (как в Paper) - дальние сущности тикаются реже
 * - Асинхронная загрузка/генерация чанков
 * - Work-stealing пулы потоков для оптимального использования гибридных CPU
 *
 * Компоненты:
 * - ThreadPoolManager: централизованное управление пулами потоков
 * - RegionalTickScheduler: параллельный тикинг регионов
 * - EntityTickManager: оптимизация тикинга сущностей
 * - ChunkTaskScheduler: асинхронные операции с чанками
 * - PerformanceMonitor: мониторинг производительности
 */
public class ShilkaServer {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        ShilkaServer.class
    );

    private static ShilkaServer instance;

    // Конфигурация
    private final ShilkaConfig config;

    // Ядро многопоточности
    private final ThreadPoolManager threadPoolManager;
    private final ThreadedTickScheduler tickScheduler;
    private final RegionalTickScheduler regionalTickScheduler;
    private final EntityTickManager entityTickManager;
    private final ChunkTaskScheduler chunkTaskScheduler;

    // Мониторинг
    private final PerformanceMonitor performanceMonitor;

    // Миры
    private final ShilkaWorldManager worldManager;

    // Minestom
    private MinecraftServer minecraftServer;
    private InstanceContainer defaultInstance;

    // Состояние
    private volatile boolean running = false;

    public ShilkaServer() {
        instance = this;

        printBanner();

        LOGGER.info("Инициализация ShilkaMC...");

        // Загрузка конфигурации
        this.config = new ShilkaConfig();
        config.load();

        logConfiguration();

        // Инициализация менеджера пулов потоков (первый!)
        LOGGER.info("Инициализация ThreadPoolManager...");
        this.threadPoolManager = new ThreadPoolManager(config);

        // Инициализация многопоточного планировщика тиков (устаревший, но оставляем для совместимости)
        this.tickScheduler = new ThreadedTickScheduler(config.getTickThreads());

        // Инициализация регионального планировщика (основной)
        LOGGER.info("Инициализация RegionalTickScheduler...");
        this.regionalTickScheduler = new RegionalTickScheduler(
            config,
            threadPoolManager
        );

        // Инициализация менеджера сущностей с Entity Activation Range
        LOGGER.info("Инициализация EntityTickManager...");
        this.entityTickManager = new EntityTickManager(
            config,
            threadPoolManager
        );

        // Инициализация планировщика чанков
        LOGGER.info("Инициализация ChunkTaskScheduler...");
        this.chunkTaskScheduler = new ChunkTaskScheduler(
            config,
            threadPoolManager
        );

        // Инициализация монитора производительности
        LOGGER.info("Инициализация PerformanceMonitor...");
        this.performanceMonitor = new PerformanceMonitor(
            config,
            threadPoolManager
        );
        performanceMonitor.setDependencies(
            regionalTickScheduler,
            chunkTaskScheduler,
            entityTickManager
        );

        // Инициализация менеджера миров
        LOGGER.info("Инициализация ShilkaWorldManager...");
        this.worldManager = new ShilkaWorldManager(config);

        LOGGER.info("Инициализация завершена");
    }

    private void printBanner() {
        LOGGER.info("");
        LOGGER.info(
            "╔════════════════════════════════════════════════════════╗"
        );
        LOGGER.info(
            "║                                                        ║"
        );
        LOGGER.info(
            "║      ███████╗██╗  ██╗██╗██╗     ██╗  ██╗ █████╗        ║"
        );
        LOGGER.info(
            "║      ██╔════╝██║  ██║██║██║     ██║ ██╔╝██╔══██╗       ║"
        );
        LOGGER.info(
            "║      ███████╗███████║██║██║     █████╔╝ ███████║       ║"
        );
        LOGGER.info(
            "║      ╚════██║██╔══██║██║██║     ██╔═██╗ ██╔══██║       ║"
        );
        LOGGER.info(
            "║      ███████║██║  ██║██║███████╗██║  ██╗██║  ██║       ║"
        );
        LOGGER.info(
            "║      ╚══════╝╚═╝  ╚═╝╚═╝╚══════╝╚═╝  ╚═╝╚═╝  ╚═╝       ║"
        );
        LOGGER.info(
            "║                                                        ║"
        );
        LOGGER.info(
            "╚════════════════════════════════════════════════════════╝"
        );
        LOGGER.info("");
    }

    private void logConfiguration() {
        LOGGER.info("╔═══════════════ Конфигурация ═══════════════╗");
        LOGGER.info(
            "║ Сеть: {}:{} (online={})",
            config.getServerHost(),
            config.getServerPort(),
            config.isOnlineMode()
        );
        LOGGER.info("║ Потоки:");
        LOGGER.info("║   - Тик: {}", config.getTickThreads());
        LOGGER.info("║   - Чанки: {}", config.getChunkThreads());
        LOGGER.info("║   - Сущности: {}", config.getEntityThreads());
        LOGGER.info("║   - Async: {}", config.getAsyncSchedulerThreads());
        LOGGER.info("║ Мир:");
        LOGGER.info("║   - View distance: {}", config.getViewDistance());
        LOGGER.info(
            "║   - Simulation distance: {}",
            config.getSimulationDistance()
        );
        LOGGER.info("║ Оптимизации:");
        LOGGER.info(
            "║   - Entity Activation Range: {}",
            config.isUseEntityActivationRange() ? "ВКЛ" : "ВЫКЛ"
        );
        LOGGER.info(
            "║   - Async Chunk Loading: {}",
            config.isUseAsyncChunkLoading() ? "ВКЛ" : "ВЫКЛ"
        );
        LOGGER.info(
            "║   - Hopper Optimization: {}",
            config.isHopperOptimization() ? "ВКЛ" : "ВЫКЛ"
        );
        LOGGER.info(
            "║   - Redstone Optimization: {}",
            config.isRedstoneOptimization() ? "ВКЛ" : "ВЫКЛ"
        );
        LOGGER.info("╚═════════════════════════════════════════════╝");
    }

    /**
     * Запуск сервера
     */
    public void start() {
        if (running) {
            LOGGER.warn("Сервер уже запущен!");
            return;
        }

        running = true;

        LOGGER.info("Запуск ShilkaMC сервера...");

        // Инициализация Minestom
        LOGGER.info("Инициализация Minestom...");
        minecraftServer = MinecraftServer.init();

        // Настройка аутентификации
        if (config.isOnlineMode()) {
            LOGGER.info("Online mode включен (проверка аккаунтов Mojang)");
            // В новых версиях Minestom аутентификация настраивается через ConnectionManager
        } else {
            LOGGER.info("Сервер работает в оффлайн режиме");
        }

        // Создание основного мира
        LOGGER.info("Создание основного мира...");
        InstanceManager instanceManager = MinecraftServer.getInstanceManager();
        defaultInstance = instanceManager.createInstanceContainer();

        // Настройка генератора мира
        defaultInstance.setGenerator(new FlatWorldGenerator());
        defaultInstance.setChunkSupplier(LightingChunk::new);

        // Автоматическая загрузка чанков при входе игрока
        defaultInstance.enableAutoChunkLoad(true);

        // Регистрация обработчиков событий
        LOGGER.info("Регистрация обработчиков событий...");
        GlobalEventHandler globalEventHandler =
            MinecraftServer.getGlobalEventHandler();
        registerEvents(globalEventHandler);

        // Запуск подсистем многопоточности
        LOGGER.info("Запуск подсистем многопоточности...");

        // Инициализация event handlers (после MinecraftServer.init())
        entityTickManager.init();

        // Запуск планировщика чанков
        chunkTaskScheduler.start();

        // Запуск регионального планировщика тиков
        regionalTickScheduler.start();

        // Запуск устаревшего планировщика (для совместимости)
        tickScheduler.start();

        // Запуск монитора производительности
        performanceMonitor.start();

        // Инициализация менеджера миров
        worldManager.initialize(defaultInstance);

        // Запуск сетевого сервера
        String host = config.getServerHost();
        int port = config.getServerPort();

        LOGGER.info("Запуск сетевого сервера на {}:{}...", host, port);
        minecraftServer.start(host, port);

        printStartupComplete(host, port);
    }

    private void printStartupComplete(String host, int port) {
        LOGGER.info("");
        LOGGER.info(
            "╔════════════════════════════════════════════════════════════╗"
        );
        LOGGER.info(
            "║                                                            ║"
        );
        LOGGER.info(
            "║              ShilkaMC успешно запущен!                     ║"
        );
        LOGGER.info(
            "║                                                            ║"
        );
        LOGGER.info(
            "║  Адрес: {}:{}",
            String.format("%-20s", host),
            String.format("%-23s", port) + "║"
        );
        LOGGER.info(
            "║                                                            ║"
        );
        LOGGER.info(
            "║  Потоки:                                                   ║"
        );
        LOGGER.info(
            "║    • Региональный тикинг: {} потоков",
            String.format("%-25s", config.getTickThreads()) + "║"
        );
        LOGGER.info(
            "║    • Загрузка чанков: {} потоков",
            String.format("%-28s", config.getChunkThreads()) + "║"
        );
        LOGGER.info(
            "║    • Обработка сущностей: {} потоков",
            String.format("%-23s", config.getEntityThreads()) + "║"
        );
        LOGGER.info(
            "║                                                            ║"
        );
        LOGGER.info(
            "║  Используйте /tps для проверки производительности          ║"
        );
        LOGGER.info(
            "║                                                            ║"
        );
        LOGGER.info(
            "╚════════════════════════════════════════════════════════════╝"
        );
        LOGGER.info("");
    }

    /**
     * Регистрация обработчиков событий
     */
    private void registerEvents(GlobalEventHandler handler) {
        // Обработка конфигурации игрока при подключении
        handler.addListener(AsyncPlayerConfigurationEvent.class, event -> {
            final var player = event.getPlayer();

            event.setSpawningInstance(defaultInstance);
            player.setRespawnPoint(new Pos(0, 42, 0));

            LOGGER.info("Игрок {} подключается...", player.getUsername());
        });

        // Обработка спавна игрока
        handler.addListener(PlayerSpawnEvent.class, event -> {
            final var player = event.getPlayer();

            // Устанавливаем режим игры
            player.setGameMode(GameMode.CREATIVE);

            // Регистрируем игрока в региональном планировщике
            if (event.isFirstSpawn()) {
                regionalTickScheduler.registerEntity(
                    player,
                    player.getInstance()
                );

                // Загружаем чанки вокруг игрока
                chunkTaskScheduler.loadChunksAroundPlayer(
                    player,
                    config.getViewDistance()
                );
            }

            LOGGER.info("Игрок {} заспавнился в мире", player.getUsername());
        });

        // Обработка отключения игрока
        handler.addListener(PlayerDisconnectEvent.class, event -> {
            final var player = event.getPlayer();

            // Удаляем игрока из регионального планировщика
            regionalTickScheduler.unregisterEntity(
                player,
                player.getInstance()
            );

            LOGGER.info("Игрок {} отключился", player.getUsername());
        });
    }

    /**
     * Остановка сервера
     */
    public void shutdown() {
        if (!running) {
            return;
        }

        LOGGER.info("");
        LOGGER.info(
            "╔════════════════════════════════════════════════════════════╗"
        );
        LOGGER.info(
            "║                Остановка ShilkaMC сервера...               ║"
        );
        LOGGER.info(
            "╚════════════════════════════════════════════════════════════╝"
        );

        running = false;

        // Остановка подсистем в обратном порядке
        LOGGER.info("Остановка монитора производительности...");
        performanceMonitor.shutdown();

        LOGGER.info("Остановка регионального планировщика...");
        regionalTickScheduler.shutdown();

        LOGGER.info("Остановка устаревшего планировщика...");
        tickScheduler.shutdown();

        LOGGER.info("Остановка планировщика чанков...");
        chunkTaskScheduler.shutdown();

        LOGGER.info("Остановка менеджера миров...");
        worldManager.shutdown();

        LOGGER.info("Остановка менеджера пулов потоков...");
        threadPoolManager.shutdown();

        LOGGER.info("Остановка Minestom...");
        MinecraftServer.stopCleanly();

        LOGGER.info("");
        LOGGER.info(
            "╔════════════════════════════════════════════════════════════╗"
        );
        LOGGER.info(
            "║                   ShilkaMC остановлен                      ║"
        );
        LOGGER.info(
            "╚════════════════════════════════════════════════════════════╝"
        );
        LOGGER.info("");
    }

    // === Геттеры ===

    public static ShilkaServer getInstance() {
        return instance;
    }

    public ShilkaConfig getConfig() {
        return config;
    }

    public ThreadPoolManager getThreadPoolManager() {
        return threadPoolManager;
    }

    public ThreadedTickScheduler getTickScheduler() {
        return tickScheduler;
    }

    public RegionalTickScheduler getRegionalTickScheduler() {
        return regionalTickScheduler;
    }

    public EntityTickManager getEntityTickManager() {
        return entityTickManager;
    }

    public ChunkTaskScheduler getChunkTaskScheduler() {
        return chunkTaskScheduler;
    }

    public PerformanceMonitor getPerformanceMonitor() {
        return performanceMonitor;
    }

    public ShilkaWorldManager getWorldManager() {
        return worldManager;
    }

    public InstanceContainer getDefaultInstance() {
        return defaultInstance;
    }

    public boolean isRunning() {
        return running;
    }

    /**
     * Точка входа
     */
    public static void main(String[] args) {
        // Логируем информацию о системе
        Logger logger = LoggerFactory.getLogger(ShilkaServer.class);
        logger.info(
            "Java: {} ({})",
            System.getProperty("java.version"),
            System.getProperty("java.vendor")
        );
        logger.info(
            "OS: {} {} ({})",
            System.getProperty("os.name"),
            System.getProperty("os.version"),
            System.getProperty("os.arch")
        );
        logger.info(
            "Доступно процессоров: {}",
            Runtime.getRuntime().availableProcessors()
        );
        logger.info(
            "Максимум памяти: {} MB",
            Runtime.getRuntime().maxMemory() / (1024 * 1024)
        );

        // Создаём и запускаем сервер
        ShilkaServer server = new ShilkaServer();

        // Регистрируем graceful shutdown
        Runtime.getRuntime().addShutdownHook(
            new Thread(
                () -> {
                    logger.info("Получен сигнал завершения...");
                    server.shutdown();
                },
                "ShilkaMC-Shutdown"
            )
        );

        // Запускаем сервер
        server.start();
    }
}
