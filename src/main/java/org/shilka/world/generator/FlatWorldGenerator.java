package org.shilka.world.generator;

import net.minestom.server.coordinate.Point;
import net.minestom.server.instance.block.Block;
import net.minestom.server.instance.generator.GenerationUnit;
import net.minestom.server.instance.generator.Generator;
import org.jetbrains.annotations.NotNull;

/**
 * Генератор плоского мира для ShilkaMC
 * Создаёт классический плоский мир с травой, землёй и бедроком
 */
public class FlatWorldGenerator implements Generator {

    private static final int BEDROCK_LEVEL = 0;
    private static final int DIRT_START = 1;
    private static final int DIRT_END = 3;
    private static final int GRASS_LEVEL = 4;

    private final Block bedrockBlock;
    private final Block dirtBlock;
    private final Block grassBlock;

    public FlatWorldGenerator() {
        this.bedrockBlock = Block.BEDROCK;
        this.dirtBlock = Block.DIRT;
        this.grassBlock = Block.GRASS_BLOCK;
    }

    /**
     * Конструктор с кастомными блоками
     */
    public FlatWorldGenerator(Block bedrock, Block dirt, Block grass) {
        this.bedrockBlock = bedrock;
        this.dirtBlock = dirt;
        this.grassBlock = grass;
    }

    @Override
    public void generate(@NotNull GenerationUnit unit) {
        Point start = unit.absoluteStart();
        Point end = unit.absoluteEnd();

        for (int x = start.blockX(); x < end.blockX(); x++) {
            for (int z = start.blockZ(); z < end.blockZ(); z++) {
                // Бедрок на уровне 0
                unit.modifier().setBlock(x, BEDROCK_LEVEL, z, bedrockBlock);

                // Земля на уровнях 1-3
                for (int y = DIRT_START; y <= DIRT_END; y++) {
                    unit.modifier().setBlock(x, y, z, dirtBlock);
                }

                // Трава на уровне 4
                unit.modifier().setBlock(x, GRASS_LEVEL, z, grassBlock);
            }
        }
    }

    /**
     * Получить высоту поверхности (для спавна игроков)
     */
    public static int getSurfaceHeight() {
        return GRASS_LEVEL + 1; // Игрок стоит НА траве
    }
}
