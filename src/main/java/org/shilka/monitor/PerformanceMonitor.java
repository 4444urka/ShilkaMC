package org.shilka.monitor;

import net.minestom.server.MinecraftServer;
import net.minestom.server.entity.Player;
import net.minestom.server.event.EventListener;
import net.minestom.server.event.server.ServerTickMonitorEvent;
import net.minestom.server.instance.Instance;
import net.minestom.server.monitoring.TickMonitor;
import org.shilka.chunk.ChunkTaskScheduler;
import org.shilka.config.ShilkaConfig;
import org.shilka.entity.EntityTickManager;
import org.shilka.thread.ThreadPoolManager;
import org.shilka.tick.region.RegionalTickScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.*;
import java.text.DecimalFormat;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Монитор производительности для ShilkaMC
 *
 * Отслеживает:
 * - TPS (Ticks Per Second)
 * - MSPT (Milliseconds Per Tick)
 * - Использование памяти (heap/non-heap)
 * - Нагрузка на CPU
 * - Статистика потоков
 * - Статистика регионов и чанков
 * - Entity тикинг и activation range
 *
 * Предоставляет:
 * - Реалтайм метрики
 * - Историю производительности
 * - Профилирование задач
 * - Предупреждения о проблемах
 */
public class PerformanceMonitor {

    private static final Logger LOGGER = LoggerFactory.getLogger(PerformanceMonitor.class);
    private static final DecimalFormat DF = new DecimalFormat("#.##");

    private static PerformanceMonitor instance;

    private final ShilkaConfig config;
    private final ThreadPoolManager threadPoolManager;

    // Зависимости (могут быть null до инициализации)
    private RegionalTickScheduler regionalTickScheduler;
    private ChunkTaskScheduler chunkTaskScheduler;
    private EntityTickManager entityTickManager;

    // История TPS
    private final double[] tpsHistory;
    private int tpsHistoryIndex;
    private final Object tpsLock = new Object();

    // История MSPT
    private final double[] msptHistory;
    private int msptHistoryIndex;

    // Метрики Minestom
    private volatile TickMonitor lastTickMonitor;

    // Память
    private final MemoryMXBean memoryBean;
    private final List<GarbageCollectorMXBean> gcBeans;
    private long lastGcCount = 0;
    private long lastGcTime = 0;

    // CPU
    private final OperatingSystemMXBean osBean;
    private final ThreadMXBean threadBean;

    // Профилирование
    private final ConcurrentHashMap<String, TimingData> timings;
    private final AtomicLong profilingStartTime;
    private volatile boolean profilingEnabled = false;

    // Предупреждения
    private final List<PerformanceWarning> recentWarnings;
    private static final int MAX_WARNINGS = 100;

    // Настройки
    private double tpsWarningThreshold = 18.0;
    private double msptWarningThreshold = 55.0;
    private double memoryWarningThreshold = 0.85; // 85%

    // Состояние
    private volatile boolean running = false;
    private ScheduledFuture<?> reportTask;

    public PerformanceMonitor(ShilkaConfig config, ThreadPoolManager threadPoolManager) {
        this.config = config;
        this.threadPoolManager = threadPoolManager;
        instance = this;

        // Инициализация истории
        this.tpsHistory = new double[600]; // 5 минут при записи каждые 0.5 секунды
        Arrays.fill(tpsHistory, 20.0);
        this.tpsHistoryIndex = 0;

        this.msptHistory = new double[600];
        Arrays.fill(msptHistory, 50.0);
        this.msptHistoryIndex = 0;

        // JMX бины
        this.memoryBean = ManagementFactory.getMemoryMXBean();
        this.gcBeans = ManagementFactory.getGarbageCollectorMXBeans();
        this.osBean = ManagementFactory.getOperatingSystemMXBean();
        this.threadBean = ManagementFactory.getThreadMXBean();

        // Профилирование
        this.timings = new ConcurrentHashMap<>();
        this.profilingStartTime = new AtomicLong(System.nanoTime());

        // Предупреждения
        this.recentWarnings = Collections.synchronizedList(new LinkedList<>());

        LOGGER.info("PerformanceMonitor инициализирован");
    }

    /**
     * Установить зависимости (после их создания)
     */
    public void setDependencies(RegionalTickScheduler regionalTickScheduler,
                                ChunkTaskScheduler chunkTaskScheduler,
                                EntityTickManager entityTickManager) {
        this.regionalTickScheduler = regionalTickScheduler;
        this.chunkTaskScheduler = chunkTaskScheduler;
        this.entityTickManager = entityTickManager;
    }

    /**
     * Запуск мониторинга
     */
    public void start() {
        if (running) {
            LOGGER.warn("PerformanceMonitor уже запущен!");
            return;
        }

        running = true;

        // Подписка на события тиков Minestom
        MinecraftServer.getGlobalEventHandler().addListener(
                EventListener.of(ServerTickMonitorEvent.class, event -> {
                    lastTickMonitor = event.getTickMonitor();
                    recordTick(event.getTickMonitor());
                })
        );

        // Периодический отчёт (каждые 30 секунд)
        reportTask = threadPoolManager.scheduleAtFixedRate(
                this::logPerformanceReport,
                30, 30, TimeUnit.SECONDS
        );

        // Периодическая проверка предупреждений (каждую секунду)
        threadPoolManager.scheduleAtFixedRate(
                this::checkWarnings,
                1, 1, TimeUnit.SECONDS
        );

        LOGGER.info("PerformanceMonitor запущен");
    }

    /**
     * Остановка мониторинга
     */
    public void shutdown() {
        if (!running) return;

        running = false;

        if (reportTask != null) {
            reportTask.cancel(false);
        }

        LOGGER.info("PerformanceMonitor остановлен");
    }

    // === Запись метрик ===

    /**
     * Записать данные тика
     */
    private void recordTick(TickMonitor monitor) {
        synchronized (tpsLock) {
            // Записываем MSPT
            double mspt = monitor.getTickTime() / 1_000_000.0; // нано -> милли
            msptHistory[msptHistoryIndex] = mspt;
            msptHistoryIndex = (msptHistoryIndex + 1) % msptHistory.length;

            // Рассчитываем TPS
            double tps = Math.min(20.0, 1000.0 / Math.max(mspt, 50.0));
            tpsHistory[tpsHistoryIndex] = tps;
            tpsHistoryIndex = (tpsHistoryIndex + 1) % tpsHistory.length;
        }
    }

    // === Получение метрик ===

    /**
     * Получить текущий TPS
     */
    public double getCurrentTPS() {
        if (regionalTickScheduler != null) {
            return regionalTickScheduler.getCurrentTPS();
        }
        return calculateAverageTPS(20); // Среднее за последнюю секунду
    }

    /**
     * Получить средний TPS за период
     */
    public double calculateAverageTPS(int samples) {
        synchronized (tpsLock) {
            double sum = 0;
            int count = Math.min(samples, tpsHistory.length);

            for (int i = 0; i < count; i++) {
                int index = (tpsHistoryIndex - 1 - i + tpsHistory.length) % tpsHistory.length;
                sum += tpsHistory[index];
            }

            return sum / count;
        }
    }

    /**
     * Получить текущий MSPT
     */
    public double getCurrentMSPT() {
        if (lastTickMonitor != null) {
            return lastTickMonitor.getTickTime() / 1_000_000.0;
        }
        return calculateAverageMSPT(20);
    }

    /**
     * Получить средний MSPT за период
     */
    public double calculateAverageMSPT(int samples) {
        synchronized (tpsLock) {
            double sum = 0;
            int count = Math.min(samples, msptHistory.length);

            for (int i = 0; i < count; i++) {
                int index = (msptHistoryIndex - 1 - i + msptHistory.length) % msptHistory.length;
                sum += msptHistory[index];
            }

            return sum / count;
        }
    }

    /**
     * Получить информацию о памяти
     */
    public MemoryInfo getMemoryInfo() {
        MemoryUsage heapUsage = memoryBean.getHeapMemoryUsage();
        MemoryUsage nonHeapUsage = memoryBean.getNonHeapMemoryUsage();

        long totalGcCount = 0;
        long totalGcTime = 0;
        for (GarbageCollectorMXBean gcBean : gcBeans) {
            totalGcCount += gcBean.getCollectionCount();
            totalGcTime += gcBean.getCollectionTime();
        }

        long gcCountDelta = totalGcCount - lastGcCount;
        long gcTimeDelta = totalGcTime - lastGcTime;
        lastGcCount = totalGcCount;
        lastGcTime = totalGcTime;

        return new MemoryInfo(
                heapUsage.getUsed(),
                heapUsage.getMax(),
                nonHeapUsage.getUsed(),
                (double) heapUsage.getUsed() / heapUsage.getMax(),
                gcCountDelta,
                gcTimeDelta
        );
    }

    /**
     * Получить информацию о CPU
     */
    public CpuInfo getCpuInfo() {
        double systemLoad = -1;
        double processLoad = -1;

        if (osBean instanceof com.sun.management.OperatingSystemMXBean sunOsBean) {
            systemLoad = sunOsBean.getCpuLoad() * 100;
            processLoad = sunOsBean.getProcessCpuLoad() * 100;
        }

        return new CpuInfo(
                osBean.getAvailableProcessors(),
                systemLoad,
                processLoad,
                threadBean.getThreadCount(),
                threadBean.getPeakThreadCount()
        );
    }

    /**
     * Получить полную сводку производительности
     */
    public PerformanceSummary getSummary() {
        double tps = getCurrentTPS();
        double mspt = getCurrentMSPT();
        MemoryInfo memory = getMemoryInfo();
        CpuInfo cpu = getCpuInfo();

        int playerCount = 0;
        int entityCount = 0;
        int loadedChunks = 0;

        for (Instance instance : MinecraftServer.getInstanceManager().getInstances()) {
            playerCount += instance.getPlayers().size();
            entityCount += instance.getEntities().size();
            loadedChunks += instance.getChunks().size();
        }

        RegionalTickScheduler.RegionStats regionStats = null;
        if (regionalTickScheduler != null) {
            regionStats = regionalTickScheduler.getStats();
        }

        ChunkTaskScheduler.ChunkStats chunkStats = null;
        if (chunkTaskScheduler != null) {
            chunkStats = chunkTaskScheduler.getStats();
        }

        EntityTickManager.EntityTickStats entityStats = null;
        if (entityTickManager != null) {
            entityStats = entityTickManager.getStats();
        }

        return new PerformanceSummary(
                tps,
                mspt,
                memory,
                cpu,
                playerCount,
                entityCount,
                loadedChunks,
                regionStats,
                chunkStats,
                entityStats
        );
    }

    // === Профилирование ===

    /**
     * Начать профилирование
     */
    public void startProfiling() {
        timings.clear();
        profilingStartTime.set(System.nanoTime());
        profilingEnabled = true;
        LOGGER.info("Профилирование запущено");
    }

    /**
     * Остановить профилирование
     */
    public void stopProfiling() {
        profilingEnabled = false;
        LOGGER.info("Профилирование остановлено");
    }

    /**
     * Записать время выполнения задачи
     */
    public void recordTiming(String name, long durationNanos) {
        if (!profilingEnabled) return;

        timings.compute(name, (key, data) -> {
            if (data == null) {
                data = new TimingData(name);
            }
            data.record(durationNanos);
            return data;
        });
    }

    /**
     * Создать таймер для измерения
     */
    public Timer startTimer(String name) {
        return new Timer(name, this);
    }

    /**
     * Получить результаты профилирования
     */
    public List<TimingData> getProfilingResults() {
        List<TimingData> results = new ArrayList<>(timings.values());
        results.sort((a, b) -> Long.compare(b.getTotalTime(), a.getTotalTime()));
        return results;
    }

    // === Предупреждения ===

    /**
     * Проверить и создать предупреждения
     */
    private void checkWarnings() {
        if (!running) return;

        double tps = getCurrentTPS();
        double mspt = getCurrentMSPT();
        MemoryInfo memory = getMemoryInfo();

        // Проверка TPS
        if (tps < tpsWarningThreshold) {
            addWarning(WarningType.LOW_TPS,
                    String.format("Низкий TPS: %.2f (порог: %.2f)", tps, tpsWarningThreshold));
        }

        // Проверка MSPT
        if (mspt > msptWarningThreshold) {
            addWarning(WarningType.HIGH_MSPT,
                    String.format("Высокий MSPT: %.2fms (порог: %.2fms)", mspt, msptWarningThreshold));
        }

        // Проверка памяти
        if (memory.usageRatio > memoryWarningThreshold) {
            addWarning(WarningType.HIGH_MEMORY,
                    String.format("Высокое использование памяти: %.1f%% (порог: %.1f%%)",
                            memory.usageRatio * 100, memoryWarningThreshold * 100));
        }

        // Проверка GC
        if (memory.gcCount > 5) {
            addWarning(WarningType.FREQUENT_GC,
                    String.format("Частые GC: %d за последнюю секунду", memory.gcCount));
        }
    }

    /**
     * Добавить предупреждение
     */
    private void addWarning(WarningType type, String message) {
        PerformanceWarning warning = new PerformanceWarning(type, message, System.currentTimeMillis());

        synchronized (recentWarnings) {
            recentWarnings.add(warning);
            if (recentWarnings.size() > MAX_WARNINGS) {
                recentWarnings.remove(0);
            }
        }

        LOGGER.warn("[Performance] {}", message);
    }

    /**
     * Получить недавние предупреждения
     */
    public List<PerformanceWarning> getRecentWarnings(int count) {
        synchronized (recentWarnings) {
            int size = recentWarnings.size();
            int start = Math.max(0, size - count);
            return new ArrayList<>(recentWarnings.subList(start, size));
        }
    }

    // === Отчёты ===

    /**
     * Вывести отчёт о производительности в лог
     */
    private void logPerformanceReport() {
        if (!running) return;

        PerformanceSummary summary = getSummary();

        LOGGER.info("╔══════════════ Отчёт о производительности ══════════════╗");
        LOGGER.info("║ TPS: {} | MSPT: {}ms",
                DF.format(summary.tps), DF.format(summary.mspt));
        LOGGER.info("║ Память: {}MB / {}MB ({}%)",
                summary.memory.usedMB(), summary.memory.maxMB(),
                DF.format(summary.memory.usageRatio * 100));
        LOGGER.info("║ Игроков: {} | Сущностей: {} | Чанков: {}",
                summary.playerCount, summary.entityCount, summary.loadedChunks);

        if (summary.regionStats != null) {
            LOGGER.info("║ Регионов: {} (активных: {})",
                    summary.regionStats.totalRegions(), summary.regionStats.activeRegions());
        }

        if (summary.chunkStats != null) {
            LOGGER.info("║ Чанки - загружено: {}, сгенерировано: {}, в очереди: {}",
                    summary.chunkStats.totalLoaded(), summary.chunkStats.totalGenerated(),
                    summary.chunkStats.pendingLoads() + summary.chunkStats.pendingGenerations());
        }

        if (summary.entityStats != null) {
            LOGGER.info("║ Сущности - активных: {}, пропущено тиков: {}%",
                    summary.entityStats.activeCount(),
                    DF.format(summary.entityStats.getSkipRate()));
        }

        LOGGER.info("║ CPU: {}% | Потоков: {}",
                DF.format(summary.cpu.processLoad), summary.cpu.threadCount);
        LOGGER.info("╚═══════════════════════════════════════════════════════════╝");
    }

    /**
     * Получить форматированный отчёт как строку (для команд)
     */
    public String getFormattedReport() {
        PerformanceSummary summary = getSummary();
        StringBuilder sb = new StringBuilder();

        sb.append("§6═══════ ShilkaMC Performance ═══════\n");
        sb.append(String.format("§eTPS: §a%.2f §7| §eMSPT: §a%.2fms\n", summary.tps, summary.mspt));
        sb.append(String.format("§eMemory: §a%dMB§7/§a%dMB §7(§a%.1f%%§7)\n",
                summary.memory.usedMB(), summary.memory.maxMB(), summary.memory.usageRatio * 100));
        sb.append(String.format("§ePlayers: §a%d §7| §eEntities: §a%d §7| §eChunks: §a%d\n",
                summary.playerCount, summary.entityCount, summary.loadedChunks));

        if (summary.regionStats != null) {
            sb.append(String.format("§eRegions: §a%d §7(§aactive: %d§7)\n",
                    summary.regionStats.totalRegions(), summary.regionStats.activeRegions()));
        }

        if (summary.entityStats != null) {
            sb.append(String.format("§eEntity Skip Rate: §a%.1f%%\n", summary.entityStats.getSkipRate()));
        }

        sb.append(String.format("§eCPU: §a%.1f%% §7| §eThreads: §a%d\n",
                summary.cpu.processLoad, summary.cpu.threadCount));
        sb.append("§6════════════════════════════════════");

        return sb.toString();
    }

    // === Настройки ===

    public void setTpsWarningThreshold(double threshold) {
        this.tpsWarningThreshold = threshold;
    }

    public void setMsptWarningThreshold(double threshold) {
        this.msptWarningThreshold = threshold;
    }

    public void setMemoryWarningThreshold(double threshold) {
        this.memoryWarningThreshold = threshold;
    }

    public static PerformanceMonitor getInstance() {
        return instance;
    }

    // === Вложенные классы ===

    /**
     * Информация о памяти
     */
    public record MemoryInfo(
            long usedHeap,
            long maxHeap,
            long usedNonHeap,
            double usageRatio,
            long gcCount,
            long gcTimeMs
    ) {
        public long usedMB() {
            return usedHeap / (1024 * 1024);
        }

        public long maxMB() {
            return maxHeap / (1024 * 1024);
        }
    }

    /**
     * Информация о CPU
     */
    public record CpuInfo(
            int availableProcessors,
            double systemLoad,
            double processLoad,
            int threadCount,
            int peakThreadCount
    ) {}

    /**
     * Полная сводка производительности
     */
    public record PerformanceSummary(
            double tps,
            double mspt,
            MemoryInfo memory,
            CpuInfo cpu,
            int playerCount,
            int entityCount,
            int loadedChunks,
            RegionalTickScheduler.RegionStats regionStats,
            ChunkTaskScheduler.ChunkStats chunkStats,
            EntityTickManager.EntityTickStats entityStats
    ) {}

    /**
     * Данные профилирования
     */
    public static class TimingData {
        private final String name;
        private final AtomicLong count = new AtomicLong(0);
        private final AtomicLong totalTime = new AtomicLong(0);
        private volatile long minTime = Long.MAX_VALUE;
        private volatile long maxTime = 0;

        public TimingData(String name) {
            this.name = name;
        }

        public void record(long durationNanos) {
            count.incrementAndGet();
            totalTime.addAndGet(durationNanos);

            if (durationNanos < minTime) minTime = durationNanos;
            if (durationNanos > maxTime) maxTime = durationNanos;
        }

        public String getName() {
            return name;
        }

        public long getCount() {
            return count.get();
        }

        public long getTotalTime() {
            return totalTime.get();
        }

        public double getAverageMs() {
            long c = count.get();
            if (c == 0) return 0;
            return (totalTime.get() / c) / 1_000_000.0;
        }

        public double getMinMs() {
            return minTime == Long.MAX_VALUE ? 0 : minTime / 1_000_000.0;
        }

        public double getMaxMs() {
            return maxTime / 1_000_000.0;
        }

        public double getTotalMs() {
            return totalTime.get() / 1_000_000.0;
        }
    }

    /**
     * Таймер для измерения
     */
    public static class Timer implements AutoCloseable {
        private final String name;
        private final PerformanceMonitor monitor;
        private final long startTime;

        public Timer(String name, PerformanceMonitor monitor) {
            this.name = name;
            this.monitor = monitor;
            this.startTime = System.nanoTime();
        }

        @Override
        public void close() {
            long duration = System.nanoTime() - startTime;
            monitor.recordTiming(name, duration);
        }
    }

    /**
     * Тип предупреждения
     */
    public enum WarningType {
        LOW_TPS,
        HIGH_MSPT,
        HIGH_MEMORY,
        FREQUENT_GC,
        LONG_TICK,
        THREAD_STARVATION
    }

    /**
     * Предупреждение о производительности
     */
    public record PerformanceWarning(
            WarningType type,
            String message,
            long timestamp
    ) {}
}
