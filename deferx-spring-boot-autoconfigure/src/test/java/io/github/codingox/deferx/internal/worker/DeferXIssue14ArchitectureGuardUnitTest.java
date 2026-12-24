package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 3 L1 架构护栏测试：
 * 确认未向 {@code deferx-core} 新增公开观测 SPI/回调/告警接口（严格保持既有 11 个契约），
 * 且未向 {@code DeferXProperties} 新增任何公开配置项（严格保持 V1 19 项配置）。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXIssue14ArchitectureGuardUnitTest {

    private static final Set<String> EXPECTED_CORE_PUBLIC_CONTRACTS = new TreeSet<>(Set.of(
            "ActiveTaskStatus",
            "CancelResult",
            "DeferXContext",
            "DeferXKey",
            "DeferXListener",
            "DeferXScheduler",
            "DeferXSnapshot",
            "DeferXType",
            "NonRetryableDeferXException",
            "RescheduleResult",
            "ScheduleResult"
    ));

    @Test
    void shouldKeepDeferXCorePublicApiStrictlyLimitedToElevenContracts() throws Exception {
        Path corePublicDir = Path.of("../deferx-core/src/main/java/io/github/codingox/deferx");
        assertThat(corePublicDir).exists().isDirectory();
        Set<String> actual;
        try (Stream<Path> stream = Files.list(corePublicDir)) {
            actual = stream
                    .filter(p -> p.toString().endsWith(".java"))
                    .map(p -> p.getFileName().toString())
                    .filter(name -> !"package-info.java".equals(name))
                    .map(name -> name.substring(0, name.length() - ".java".length()))
                    .collect(Collectors.toCollection(TreeSet::new));
        }
        assertThat(actual)
                .as("deferx-core 公开契约必须严格限于既有 11 个，禁止新增观测 SPI 或告警接口")
                .isEqualTo(EXPECTED_CORE_PUBLIC_CONTRACTS);
    }

    @Test
    void shouldKeepDeferXPropertiesStrictlyAtNineteenLeafFields() {
        List<String> leafPaths = new java.util.ArrayList<>();
        collectLeafProperties(DeferXProperties.class, "deferx", leafPaths);
        assertThat(leafPaths)
                .as("V1 公开配置项必须严格保持 19 项，不得新增观测/告警配置项: %s", leafPaths)
                .hasSize(19);
    }

    private static void collectLeafProperties(Class<?> type, String prefix, List<String> out) {
        for (Field f : type.getDeclaredFields()) {
            if (Modifier.isStatic(f.getModifiers()) || f.isSynthetic()) {
                continue;
            }
            Class<?> fieldType = f.getType();
            if (fieldType.getDeclaringClass() == DeferXProperties.class) {
                collectLeafProperties(fieldType, prefix + "." + f.getName(), out);
            } else {
                out.add(prefix + "." + f.getName());
            }
        }
    }
}
