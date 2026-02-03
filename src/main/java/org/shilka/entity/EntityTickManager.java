package org.shilka.entity;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import net.minestom.server.MinecraftServer;
import net.minestom.server.coordinate.Pos;
import net.minestom.server.entity.*;
import net.minestom.server.event.EventListener;
import net.minestom.server.event.entity.EntityDespawnEvent;
import net.minestom.server.event.entity.EntitySpawnEvent;
import net.minestom.server.instance.Instance;
import org.shilka.config.ShilkaConfig;
import org.shilka.thread.ThreadPoolManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Менеджер тикинга сущностей с оптимизацией Entity Activation Range (как в PaperMC)
 *
 * Entity Activation Range - это оптимизация, которая ограничивает тикание сущностей
 * в зависимости от их расстояния до ближайшего игрока. Дальние сущности тикаются
 * реже или не тикаются вообще, что значительно снижает нагрузку на сервер.
 *
 * Категории сущностей:
 * - Monsters (враждебные мобы): полный тик в радиусе 32 блоков
 * - Animals (животные): полный тик в радиусе 32 блоков
 * - Misc (остальные): полный тик в радиусе 16 блоков
 * - Villagers: полный тик в радиусе 32 блоков (важны для торговли)
 *
 * За пределами радиуса активации:
 * - Сущности получают "ленивый" тик (1 раз в 20 тиков)
 * - AI не обновляется
 * - Физика минимальна
 */
public class EntityTickManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        EntityTickManager.class
    );

    private static EntityTickManager instance;

    private final ShilkaConfig config;
    private final ThreadPoolManager threadPoolManager;

    // Отслеживаемые сущности по мирам
    private final ConcurrentHashMap<Instance, Set<Entity>> entitiesByInstance;

    // Кеш состояния активации сущностей
    private final ConcurrentHashMap<
        Entity,
        EntityActivationState
    > activationStates;

    // Радиусы активации (в блоках)
    private int monsterActivationRange;
    private int animalActivationRange;
    private int miscActivationRange;
    private int villagerActivationRange;

    // Настройки оптимизации
    private boolean enableActivationRange;
    private int maxEntityCollisions;
    private int lazyTickInterval = 20; // Ленивый тик каждые 20 тиков (1 секунда)

    // Статистика
    private final AtomicLong totalEntitiesTicked = new AtomicLong(0);
    private final AtomicLong totalEntitiesSkipped = new AtomicLong(0);
    private final AtomicLong totalLazyTicks = new AtomicLong(0);

    public EntityTickManager(
        ShilkaConfig config,
        ThreadPoolManager threadPoolManager
    ) {
        this.config = config;
        this.threadPoolManager = threadPoolManager;
        instance = this;

        this.entitiesByInstance = new ConcurrentHashMap<>();
        this.activationStates = new ConcurrentHashMap<>();

        loadConfig();
        // Event handlers will be registered later via init() after MinecraftServer.init()

        LOGGER.info("EntityTickManager инициализирован");
        LOGGER.info(
            "  Entity Activation Range: {}",
            enableActivationRange ? "включен" : "выключен"
        );
        if (enableActivationRange) {
            LOGGER.info(
                "  Радиусы: monsters={}, animals={}, misc={}, villagers={}",
                monsterActivationRange,
                animalActivationRange,
                miscActivationRange,
                villagerActivationRange
            );
        }
    }

    /**
     * Инициализация обработчиков событий (вызывать после MinecraftServer.init())
     */
    public void init() {
        registerEventHandlers();
        LOGGER.info("EntityTickManager event handlers registered");
    }

    private void loadConfig() {
        this.enableActivationRange = config.isUseEntityActivationRange();
        this.monsterActivationRange = config.getEntityActivationRangeMonsters();
        this.animalActivationRange = config.getEntityActivationRangeAnimals();
        this.miscActivationRange = config.getEntityActivationRangeMisc();
        this.villagerActivationRange = 32; // Фиксированный радиус для жителей
        this.maxEntityCollisions = config.getMaxEntityCollisions();
    }

    private void registerEventHandlers() {
        var globalHandler = MinecraftServer.getGlobalEventHandler();

        // Регистрация сущности при спавне
        globalHandler.addListener(
            EventListener.of(EntitySpawnEvent.class, event -> {
                Entity entity = event.getEntity();
                Instance instance = event.getInstance();

                if (shouldTrackEntity(entity)) {
                    trackEntity(entity, instance);
                }
            })
        );

        // Удаление сущности при деспавне
        globalHandler.addListener(
            EventListener.of(EntityDespawnEvent.class, event -> {
                Entity entity = event.getEntity();
                Instance instance = event.getInstance();

                untrackEntity(entity, instance);
            })
        );
    }

    /**
     * Проверить, нужно ли отслеживать сущность
     */
    private boolean shouldTrackEntity(Entity entity) {
        // Игроков всегда тикаем полностью
        if (entity instanceof Player) {
            return false;
        }
        // Отслеживаем все остальные LivingEntity
        return entity instanceof LivingEntity;
    }

    /**
     * Начать отслеживание сущности
     */
    public void trackEntity(Entity entity, Instance instance) {
        if (entity == null || instance == null) return;

        entitiesByInstance
            .computeIfAbsent(instance, k -> ConcurrentHashMap.newKeySet())
            .add(entity);

        activationStates.put(entity, new EntityActivationState(entity));

        LOGGER.trace(
            "Сущность {} добавлена в отслеживание",
            entity.getEntityType()
        );
    }

    /**
     * Прекратить отслеживание сущности
     */
    public void untrackEntity(Entity entity, Instance instance) {
        if (entity == null) return;

        if (instance != null) {
            Set<Entity> entities = entitiesByInstance.get(instance);
            if (entities != null) {
                entities.remove(entity);
            }
        }

        activationStates.remove(entity);
    }

    /**
     * Обновить состояние активации всех сущностей
     * Вызывается каждый тик из основного цикла
     */
    public void updateActivationStates(long currentTick) {
        if (!enableActivationRange) return;

        // Параллельное обновление для каждого мира
        for (var entry : entitiesByInstance.entrySet()) {
            Instance instance = entry.getKey();
            Set<Entity> entities = entry.getValue();

            if (entities.isEmpty()) continue;

            // Получаем позиции всех игроков в мире
            List<Pos> playerPositions = instance
                .getPlayers()
                .stream()
                .map(Player::getPosition)
                .toList();

            if (playerPositions.isEmpty()) {
                // Нет игроков - все сущности неактивны
                for (Entity entity : entities) {
                    EntityActivationState state = activationStates.get(entity);
                    if (state != null) {
                        state.setActive(false);
                    }
                }
                continue;
            }

            // Обновляем состояние каждой сущности
            threadPoolManager.submitEntity(() -> {
                for (Entity entity : entities) {
                    if (entity.isRemoved()) continue;

                    EntityActivationState state = activationStates.get(entity);
                    if (state == null) continue;

                    boolean shouldBeActive = checkActivation(
                        entity,
                        playerPositions
                    );
                    state.setActive(shouldBeActive);
                    state.setLastCheckTick(currentTick);
                }
            });
        }
    }

    /**
     * Проверить, должна ли сущность быть активной
     */
    private boolean checkActivation(Entity entity, List<Pos> playerPositions) {
        Pos entityPos = entity.getPosition();
        int activationRange = getActivationRange(entity);
        double activationRangeSquared = activationRange * activationRange;

        for (Pos playerPos : playerPositions) {
            double distanceSquared = entityPos.distanceSquared(playerPos);
            if (distanceSquared <= activationRangeSquared) {
                return true;
            }
        }

        return false;
    }

    /**
     * Получить радиус активации для сущности
     */
    private int getActivationRange(Entity entity) {
        EntityType type = entity.getEntityType();

        // Враждебные мобы
        if (isMonster(type)) {
            return monsterActivationRange;
        }

        // Животные
        if (isAnimal(type)) {
            return animalActivationRange;
        }

        // Жители
        if (type == EntityType.VILLAGER) {
            return villagerActivationRange;
        }

        // Всё остальное
        return miscActivationRange;
    }

    /**
     * Проверить, является ли тип враждебным мобом
     */
    private boolean isMonster(EntityType type) {
        return (
            type == EntityType.ZOMBIE ||
            type == EntityType.SKELETON ||
            type == EntityType.CREEPER ||
            type == EntityType.SPIDER ||
            type == EntityType.ENDERMAN ||
            type == EntityType.WITCH ||
            type == EntityType.BLAZE ||
            type == EntityType.GHAST ||
            type == EntityType.WITHER_SKELETON ||
            type == EntityType.PHANTOM ||
            type == EntityType.DROWNED ||
            type == EntityType.HUSK ||
            type == EntityType.STRAY ||
            type == EntityType.PILLAGER ||
            type == EntityType.VINDICATOR ||
            type == EntityType.RAVAGER ||
            type == EntityType.VEX ||
            type == EntityType.EVOKER ||
            type == EntityType.WARDEN ||
            type == EntityType.PIGLIN_BRUTE ||
            type == EntityType.HOGLIN ||
            type == EntityType.ZOGLIN
        );
    }

    /**
     * Проверить, является ли тип животным
     */
    private boolean isAnimal(EntityType type) {
        return (
            type == EntityType.PIG ||
            type == EntityType.COW ||
            type == EntityType.SHEEP ||
            type == EntityType.CHICKEN ||
            type == EntityType.HORSE ||
            type == EntityType.DONKEY ||
            type == EntityType.MULE ||
            type == EntityType.WOLF ||
            type == EntityType.CAT ||
            type == EntityType.OCELOT ||
            type == EntityType.RABBIT ||
            type == EntityType.PARROT ||
            type == EntityType.FOX ||
            type == EntityType.BEE ||
            type == EntityType.GOAT ||
            type == EntityType.FROG ||
            type == EntityType.CAMEL ||
            type == EntityType.SNIFFER ||
            type == EntityType.AXOLOTL ||
            type == EntityType.GLOW_SQUID ||
            type == EntityType.SQUID ||
            type == EntityType.DOLPHIN ||
            type == EntityType.TURTLE ||
            type == EntityType.PANDA ||
            type == EntityType.POLAR_BEAR ||
            type == EntityType.LLAMA ||
            type == EntityType.TRADER_LLAMA
        );
    }

    /**
     * Проверить, можно ли тикать сущность на данном тике
     */
    public TickDecision shouldTickEntity(Entity entity, long currentTick) {
        if (!enableActivationRange) {
            return TickDecision.FULL_TICK;
        }

        // Игроки всегда тикаются полностью
        if (entity instanceof Player) {
            return TickDecision.FULL_TICK;
        }

        EntityActivationState state = activationStates.get(entity);
        if (state == null) {
            return TickDecision.FULL_TICK;
        }

        if (state.isActive()) {
            totalEntitiesTicked.incrementAndGet();
            return TickDecision.FULL_TICK;
        }

        // Неактивная сущность - проверяем ленивый тик
        if (currentTick % lazyTickInterval == 0) {
            totalLazyTicks.incrementAndGet();
            return TickDecision.LAZY_TICK;
        }

        totalEntitiesSkipped.incrementAndGet();
        return TickDecision.SKIP;
    }

    /**
     * Выполнить ленивый тик для сущности
     * Минимальная обработка для неактивных сущностей
     */
    public void lazyTickEntity(Entity entity) {
        if (entity == null || entity.isRemoved()) return;

        // Ленивый тик включает:
        // 1. Базовую физику (гравитация)
        // 2. Проверку здоровья (урон от окружения)
        // 3. Таймеры (время жизни, деспавн)

        // Minestom обрабатывает это внутренне, но мы можем добавить кастомную логику
        // TODO: Добавить кастомную логику ленивого тика если нужно
    }

    // === Методы для оптимизации коллизий ===

    /**
     * Получить максимальное количество коллизий для сущности
     */
    public int getMaxCollisions(Entity entity) {
        return maxEntityCollisions;
    }

    /**
     * Проверить, нужно ли обрабатывать коллизию
     */
    public boolean shouldProcessCollision(
        Entity entity,
        int currentCollisions
    ) {
        return currentCollisions < maxEntityCollisions;
    }

    // === Статистика ===

    /**
     * Получить статистику тикинга сущностей
     */
    public EntityTickStats getStats() {
        int totalTracked = 0;
        int activeCount = 0;
        int inactiveCount = 0;

        for (Set<Entity> entities : entitiesByInstance.values()) {
            totalTracked += entities.size();
        }

        for (EntityActivationState state : activationStates.values()) {
            if (state.isActive()) {
                activeCount++;
            } else {
                inactiveCount++;
            }
        }

        return new EntityTickStats(
            totalTracked,
            activeCount,
            inactiveCount,
            totalEntitiesTicked.get(),
            totalEntitiesSkipped.get(),
            totalLazyTicks.get()
        );
    }

    /**
     * Сбросить статистику
     */
    public void resetStats() {
        totalEntitiesTicked.set(0);
        totalEntitiesSkipped.set(0);
        totalLazyTicks.set(0);
    }

    // === Геттеры и сеттеры ===

    public boolean isEnableActivationRange() {
        return enableActivationRange;
    }

    public void setEnableActivationRange(boolean enable) {
        this.enableActivationRange = enable;
        LOGGER.info(
            "Entity Activation Range: {}",
            enable ? "включен" : "выключен"
        );
    }

    public void setMonsterActivationRange(int range) {
        this.monsterActivationRange = range;
    }

    public void setAnimalActivationRange(int range) {
        this.animalActivationRange = range;
    }

    public void setMiscActivationRange(int range) {
        this.miscActivationRange = range;
    }

    public void setLazyTickInterval(int interval) {
        this.lazyTickInterval = Math.max(1, interval);
    }

    public static EntityTickManager getInstance() {
        return instance;
    }

    // === Вложенные классы ===

    /**
     * Решение о тике сущности
     */
    public enum TickDecision {
        /**
         * Полный тик - все системы обновляются
         */
        FULL_TICK,

        /**
         * Ленивый тик - только базовые системы
         */
        LAZY_TICK,

        /**
         * Пропустить тик
         */
        SKIP,
    }

    /**
     * Состояние активации сущности
     */
    public static class EntityActivationState {

        private final Entity entity;
        private volatile boolean active;
        private volatile long lastCheckTick;
        private volatile long activeSinceTick;
        private volatile int immunityTicks; // Тиков иммунитета к деактивации после активации

        public EntityActivationState(Entity entity) {
            this.entity = entity;
            this.active = true; // По умолчанию активна при спавне
            this.lastCheckTick = 0;
            this.activeSinceTick = 0;
            this.immunityTicks = 20; // 1 секунда иммунитета
        }

        public boolean isActive() {
            return active || immunityTicks > 0;
        }

        public void setActive(boolean active) {
            if (active && !this.active) {
                // Сущность активировалась - даём иммунитет
                this.activeSinceTick = lastCheckTick;
                this.immunityTicks = 20;
            }
            this.active = active;

            if (immunityTicks > 0) {
                immunityTicks--;
            }
        }

        public void setLastCheckTick(long tick) {
            this.lastCheckTick = tick;
        }

        public Entity getEntity() {
            return entity;
        }

        public long getLastCheckTick() {
            return lastCheckTick;
        }

        public long getActiveSinceTick() {
            return activeSinceTick;
        }
    }

    /**
     * Статистика тикинга сущностей
     */
    public record EntityTickStats(
        int totalTracked,
        int activeCount,
        int inactiveCount,
        long totalTicked,
        long totalSkipped,
        long totalLazyTicks
    ) {
        public double getSkipRate() {
            long total = totalTicked + totalSkipped + totalLazyTicks;
            if (total == 0) return 0;
            return ((double) totalSkipped / total) * 100;
        }

        public double getLazyTickRate() {
            long total = totalTicked + totalSkipped + totalLazyTicks;
            if (total == 0) return 0;
            return ((double) totalLazyTicks / total) * 100;
        }
    }
}
