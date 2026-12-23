package io.github.codingox.deferx.internal;

import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * deferx-core 模块 L1 骨架快测：核验运行时 JVM 与编译字节码均为 Java 17。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXCoreSkeletonTest {

    private static final int JAVA_17_MAJOR_VERSION = 61;

    @Test
    void shouldCompileAndRunOnJava17() throws IOException {
        assertThat(Runtime.version().feature()).isEqualTo(17);
        assertThat(DeferXCoreMarker.class.getPackage().getName())
                .isEqualTo("io.github.codingox.deferx.internal");

        // 通过类加载器验证 package-info 字节码存在，避免使用 Java 9+ 废弃的 Package.getPackage
        try (InputStream pkgInfo = DeferXCoreMarker.class.getClassLoader()
                .getResourceAsStream("io/github/codingox/deferx/package-info.class")) {
            assertThat(pkgInfo).as("io.github.codingox.deferx.package-info.class 必须存在").isNotNull();
        }

        // 读取 class 文件头魔数后的次/主版本号：偏移 0..3 为 0xCAFEBABE，4..5 minor，6..7 major
        String resourcePath = DeferXCoreMarker.class.getName().replace('.', '/') + ".class";
        try (InputStream in = DeferXCoreMarker.class.getClassLoader().getResourceAsStream(resourcePath)) {
            assertThat(in).as("应能加载 DeferXCoreMarker 字节码资源").isNotNull();
            try (DataInputStream dis = new DataInputStream(in)) {
                int magic = dis.readInt();
                dis.readUnsignedShort(); // minor version
                int major = dis.readUnsignedShort();
                assertThat(magic).isEqualTo(0xCAFEBABE);
                assertThat(major).isEqualTo(JAVA_17_MAJOR_VERSION);
            }
        }
    }
}
