package io.github.codingox.deferx.bench;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 压测靶场高危复位接口默认禁用边界 L1 单元测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class BenchControllerResetGuardUnitTest {

    @Test
    void shouldRejectResetByDefaultWhenAllowResetPropertyIsNotEnabled() {
        JdbcTemplate failingJdbc = new JdbcTemplate() {
            @Override
            public int update(String sql) {
                throw new AssertionError("默认禁用态绝不允许执行 SQL: " + sql);
            }
        };
        MockEnvironment env = new MockEnvironment();
        BenchController controller = new BenchController(
                null,
                failingJdbc,
                null,
                new BenchControlState(),
                null,
                env);

        ResponseEntity<?> response = controller.reset(true);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(response.getBody()).isNotNull();
    }
}
