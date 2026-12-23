package io.github.codingox.deferx.probe;

import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.support.EncodedResource;
import org.springframework.jdbc.datasource.init.ScriptUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;

/**
 * 权威建表脚本加载器。
 *
 * <p>直接读取仓库根目录 {@code docs/sql/} 下的权威 DDL 脚本并原样执行，
 * 严禁在 {@code src/test/resources} 中复制或改写方言副本。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class AuthoritativeDdlLoader {

    public static final String REPO_ROOT_PROPERTY = "deferx.repo.root";
    public static final String MYSQL_DDL_RELATIVE_PATH = "docs/sql/deferx-mysql.sql";
    public static final String POSTGRES_DDL_RELATIVE_PATH = "docs/sql/deferx-postgresql.sql";

    private AuthoritativeDdlLoader() {
    }

    /**
     * 解析权威 MySQL DDL 真实路径。
     */
    public static Path resolveMySqlDdlPath() {
        return resolveDdlPath(MYSQL_DDL_RELATIVE_PATH);
    }

    /**
     * 解析权威 PostgreSQL DDL 真实路径。
     */
    public static Path resolvePostgresDdlPath() {
        return resolveDdlPath(POSTGRES_DDL_RELATIVE_PATH);
    }

    /**
     * 在给定数据库连接上直接执行权威 DDL 脚本。
     *
     * @param connection 目标数据库连接
     * @param ddlPath    权威 DDL 文件绝对路径
     */
    public static void execute(Connection connection, Path ddlPath) {
        if (!Files.isRegularFile(ddlPath)) {
            throw new IllegalStateException("权威 DDL 文件不存在: " + ddlPath);
        }
        EncodedResource resource = new EncodedResource(new FileSystemResource(ddlPath), StandardCharsets.UTF_8);
        ScriptUtils.executeSqlScript(connection, resource);
    }

    private static Path resolveDdlPath(String relativePath) {
        String configuredRoot = System.getProperty(REPO_ROOT_PROPERTY);
        if (configuredRoot != null && !configuredRoot.isBlank()) {
            Path candidate = Path.of(configuredRoot).toAbsolutePath().normalize().resolve(relativePath);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            throw new IllegalStateException(
                    "系统属性 " + REPO_ROOT_PROPERTY + " 指向的目录下未找到权威 DDL: " + candidate);
        }

        // 兜底：从当前工作目录逐级向上查找仓库根
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            Path candidate = current.resolve(relativePath);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException(
                "未找到权威 DDL " + relativePath + "，请确认工作目录或设置 -D" + REPO_ROOT_PROPERTY);
    }
}
