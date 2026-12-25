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
 * 工单 #14 切片 3 L1 架构护栏测试（按 ADR-0019 同步更新）：
 * 确认 {@code deferx-core} 严格保持 V1 原 11 个 + ADR-0019 新增 4 个公开契约（共 15 个），
 * 禁止未批准新增其他子包 SPI 或告警通道，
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
            "DeferXTerminalFailureEvent",
            "DeferXTerminalFailureNotifier",
            "DeferXType",
            "NonRetryableDeferXException",
            "RescheduleResult",
            "ScheduleResult",
            "TerminalFailureCategory",
            "TerminalFailureSubReason"
    ));

    @Test
    void shouldKeepDeferXCorePublicApiStrictlyLimitedToApprovedContracts() throws Exception {
        Path corePublicDir = Path.of("../deferx-core/src/main/java/io/github/codingox/deferx");
        assertThat(corePublicDir).exists().isDirectory();
        Set<String> allRelativeJavaFiles;
        try (Stream<Path> stream = Files.walk(corePublicDir)) {
            allRelativeJavaFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(".java"))
                    .map(corePublicDir::relativize)
                    .map(p -> p.toString().replace('\\', '/'))
                    .collect(Collectors.toCollection(TreeSet::new));
        }
        Set<String> expectedAll = new TreeSet<>(Set.of(
                "package-info.java",
                "internal/DeferXCoreMarker.java"
        ));
        EXPECTED_CORE_PUBLIC_CONTRACTS.forEach(name -> expectedAll.add(name + ".java"));
        assertThat(allRelativeJavaFiles)
                .as("deferx-core 递归源码集合必须严格限于 V1 原 11 个 + ADR-0019 新增 4 个公开契约（共 15 个）与内部标记类，禁止未批准新增其他子包 SPI 或告警通道")
                .isEqualTo(expectedAll);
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
