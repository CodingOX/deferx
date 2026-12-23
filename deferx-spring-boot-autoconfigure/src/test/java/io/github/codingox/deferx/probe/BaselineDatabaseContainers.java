package io.github.codingox.deferx.probe;

import com.github.dockerjava.api.command.InspectImageResponse;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

/**
 * 双库基础探针容器工厂与元信息采集工具。
 *
 * <p>固定使用 Docker Hub 官方镜像与 digest，严格禁止写入任何内网镜像仓库地址。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class BaselineDatabaseContainers {

    public static final String MYSQL_57_IMAGE =
            "docker.io/library/mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb";
    public static final String MYSQL_80_IMAGE =
            "docker.io/library/mysql:8.0.45@sha256:529b4afa138686871cf698617ef6e347a857179fa2c58e6811b6c20862a1cd6a";
    public static final String POSTGRES_15_IMAGE =
            "docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd";

    public static final String DATABASE_NAME = "deferx_probe";
    public static final String USERNAME = "deferx_test";
    public static final String PASSWORD = "deferx_test_pwd";

    private BaselineDatabaseContainers() {
    }

    /**
     * 创建隔离的 MySQL 5.7.44 容器（linux/amd64、utf8mb4、严格 SQL 模式、UTC 会话时区）。
     */
    public static MySQLContainer<?> newMySqlContainer() {
        DockerImageName imageName = DockerImageName.parse(MYSQL_57_IMAGE).asCompatibleSubstituteFor("mysql");
        return new MySQLContainer<>(imageName)
                // MySQL 5.7.44 无原生 arm64 镜像，显式声明 linux/amd64 运行平台
                .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
                .withCommand(
                        "--character-set-server=utf8mb4",
                        "--collation-server=utf8mb4_unicode_ci",
                        "--sql-mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER"
                )
                .withDatabaseName(DATABASE_NAME)
                .withUsername(USERNAME)
                .withPassword(PASSWORD)
                .withStartupTimeout(Duration.ofSeconds(180))
                .withUrlParam("useUnicode", "true")
                .withUrlParam("characterEncoding", "UTF-8")
                .withUrlParam("connectionTimeZone", "UTC")
                .withUrlParam("forceConnectionTimeZoneToSession", "true")
                .withUrlParam("useSSL", "false");
    }

    /**
     * 创建隔离的 MySQL 8.0.45 容器（用于补测带表名前缀的活跃唯一键冲突报告，不固定 amd64 平台）。
     */
    public static MySQLContainer<?> newMySql80Container() {
        DockerImageName imageName = DockerImageName.parse(MYSQL_80_IMAGE).asCompatibleSubstituteFor("mysql");
        return new MySQLContainer<>(imageName)
                .withCommand(
                        "--character-set-server=utf8mb4",
                        "--collation-server=utf8mb4_unicode_ci",
                        "--sql-mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,ERROR_FOR_DIVISION_BY_ZERO"
                )
                .withDatabaseName(DATABASE_NAME)
                .withUsername(USERNAME)
                .withPassword(PASSWORD)
                .withStartupTimeout(Duration.ofSeconds(180))
                .withUrlParam("useUnicode", "true")
                .withUrlParam("characterEncoding", "UTF-8")
                .withUrlParam("connectionTimeZone", "UTC")
                .withUrlParam("forceConnectionTimeZoneToSession", "true")
                .withUrlParam("useSSL", "false")
                .withUrlParam("allowPublicKeyRetrieval", "true");
    }

    /**
     * 创建隔离的 PostgreSQL 15 容器。
     */
    public static PostgreSQLContainer<?> newPostgresContainer() {
        DockerImageName imageName = DockerImageName.parse(POSTGRES_15_IMAGE).asCompatibleSubstituteFor("postgres");
        return new PostgreSQLContainer<>(imageName)
                .withDatabaseName(DATABASE_NAME)
                .withUsername(USERNAME)
                .withPassword(PASSWORD)
                .withStartupTimeout(Duration.ofSeconds(120));
    }

    /**
     * 采集容器镜像 digest、运行架构、JDBC 驱动版本与真实数据库服务端版本。
     */
    public static DatabaseMetadataSnapshot inspect(
            JdbcDatabaseContainer<?> container,
            Connection connection,
            String serverVersionSql) throws SQLException {
        String imageName = container.getDockerImageName();
        InspectImageResponse imageInfo = container.getDockerClient()
                .inspectImageCmd(imageName)
                .exec();
        List<String> repoDigests = imageInfo.getRepoDigests() != null ? imageInfo.getRepoDigests() : List.of();
        String os = imageInfo.getOs() != null ? imageInfo.getOs() : "unknown";
        String arch = imageInfo.getArch() != null ? imageInfo.getArch() : "unknown";

        DatabaseMetaData meta = connection.getMetaData();
        String serverVersion;
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(serverVersionSql)) {
            rs.next();
            serverVersion = rs.getString(1);
        }

        return new DatabaseMetadataSnapshot(
                imageName,
                repoDigests,
                os + "/" + arch,
                meta.getDriverName(),
                meta.getDriverVersion(),
                serverVersion
        );
    }

    /**
     * 容器与 JDBC 基线元信息快照。
     */
    public record DatabaseMetadataSnapshot(
            String dockerImageName,
            List<String> repoDigests,
            String platform,
            String driverName,
            String driverVersion,
            String serverVersion
    ) {
        public String formatForLog(String label, String ddlPath) {
            return String.format(
                    "[%s 基线元信息] serverVersion=%s | driver=%s %s | image=%s | repoDigests=%s | platform=%s | ddl=%s",
                    label, serverVersion, driverName, driverVersion, dockerImageName, repoDigests, platform, ddlPath
            );
        }
    }
}
