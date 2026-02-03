package org.shilka.tick;

/**
 * Интерфейс для задач, выполняемых в тиках сервера
 */
public interface TickableTask {

    /**
     * Выполнить тик задачи
     * @param currentTick текущий тик сервера
     */
    void tick(long currentTick);

    /**
     * Проверить, должна ли задача выполняться на данном тике
     * @param currentTick текущий тик сервера
     * @return true если задача должна выполниться
     */
    default boolean shouldTick(long currentTick) {
        return true;
    }

    /**
     * Получить имя задачи для логирования
     * @return имя задачи
     */
    String getName();

    /**
     * Получить приоритет задачи (выше = важнее)
     * @return приоритет (по умолчанию 0)
     */
    default int getPriority() {
        return 0;
    }

    /**
     * Получить интервал выполнения задачи в тиках
     * @return интервал (1 = каждый тик)
     */
    default int getTickInterval() {
        return 1;
    }
}
