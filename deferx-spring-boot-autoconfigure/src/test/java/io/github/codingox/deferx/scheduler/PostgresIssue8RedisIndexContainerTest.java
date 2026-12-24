package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #8 PostgreSQL 15 + Redis 6.2：改期更新索引、取消移除成员。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresIssue8RedisIndexContainerTest extends AbstractIssue8RedisIndexContainerTest {

    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";
    private static final String REDIS_PREFIX = "deferx:test:issue8-pg";

    private static PostgreSQLContainer<?> postgres;
    private static GenericContainer<?> redis;
    private static Issue8ContainerHarness harness;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws Exception {
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        postgres.start();
        redis = new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE))
                .withExposedPorts(6379)
                .withStartupTimeout(Duration.ofSeconds(60));
        redis.start();
        var info = redis.execInContainer("redis-cli", "INFO", "server");
        assertThat(info.getStdout()).as("验收 Redis 6.2.x").contains("redis_version:6.2");
        harness = Issue8ContainerHarness.startWithRedis(
                postgres, Issue8ContainerHarness.Dialect.POSTGRES, redis, REDIS_PREFIX);
    }

    @AfterAll
    static void tearDown() {
        if (harness != null) {
            harness.close();
        }
        if (redis != null) {
            redis.stop();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Override
    protected Issue8ContainerHarness harness() {
        return harness;
    }
}
