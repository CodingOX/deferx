package io.github.codingox.deferx.internal.jdbc;

import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.ResourceTransactionManager;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * 严格解析唯一的 {@link DataSource} 与匹配的本地 {@link PlatformTransactionManager}。
 *
 * <p>规则：禁止凭两个独立 {@code @Primary} Bean 猜测二者连接同一数据源；
 * 候选不唯一、非本地 JDBC 事务管理器或底层数据源不一致时，一律启动失败并列出候选 Bean 名称。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXJdbcResourceResolver {

    private DeferXJdbcResourceResolver() {
    }

    /**
     * 解析唯一的 {@link DataSource} 与匹配的本地 JDBC {@link PlatformTransactionManager}。
     *
     * @param beanFactory Spring Bean 工厂
     * @return 校验通过的 JDBC 资源组合
     */
    public static DeferXJdbcResources resolve(ListableBeanFactory beanFactory) {
        String dsBeanName = resolveSingleCandidate(
                beanFactory, DataSource.class, "DataSource",
                "请明确指定唯一主 DataSource 或使用 @Primary，或显式设置 deferx.enabled=false"
        );
        DataSource dataSource = beanFactory.getBean(dsBeanName, DataSource.class);

        String tmBeanName = resolveSingleCandidate(
                beanFactory, PlatformTransactionManager.class, "PlatformTransactionManager",
                "请明确指定与 DataSource 匹配的唯一本地事务管理器或使用 @Primary，或显式设置 deferx.enabled=false"
        );
        PlatformTransactionManager txManager = beanFactory.getBean(tmBeanName, PlatformTransactionManager.class);

        if (!(txManager instanceof ResourceTransactionManager rtm)) {
            throw new IllegalStateException(String.format(
                    "DeferX 不支持非 JDBC 本地事务管理器 Bean [%s] (类型: %s)；请提供绑定 DataSource 的 ResourceTransactionManager（如 DataSourceTransactionManager）",
                    tmBeanName, txManager.getClass().getName()
            ));
        }

        Object resourceFactory = rtm.getResourceFactory();
        if (!(resourceFactory instanceof DataSource txDataSource)) {
            throw new IllegalStateException(String.format(
                    "DeferX 事务管理器 Bean [%s] 的资源工厂不是 DataSource (实际类型: %s)",
                    tmBeanName, resourceFactory != null ? resourceFactory.getClass().getName() : "null"
            ));
        }

        if (dataSource != txDataSource) {
            boolean compatibleProxy = dataSource instanceof TransactionAwareDataSourceProxy
                    && unwrapDelegating(dataSource) == unwrapDelegating(txDataSource);
            if (!compatibleProxy) {
                throw new IllegalStateException(String.format(
                        "DeferX 解析到的 DataSource [%s] 与事务管理器 [%s] 绑定的 DataSource 引用不一致；"
                                + "普通 DelegatingDataSource 包装会导致 DataSourceUtils 脱离事务资源键（仅允许同实例或 TransactionAwareDataSourceProxy），"
                                + "禁止仅凭两个独立 @Primary Bean 或解包后相同而静默放行",
                        dsBeanName, tmBeanName
                ));
            }
        }

        DeferXDatabaseDialect dialect = DeferXSchemaValidator.detectDialectAndValidateSchema(txDataSource, dsBeanName);
        return new DeferXJdbcResources(dsBeanName, dataSource, txDataSource, tmBeanName, txManager, dialect);
    }

    private static <T> String resolveSingleCandidate(
            ListableBeanFactory beanFactory,
            Class<T> type,
            String label,
            String hint) {
        String[] candidates = beanFactory.getBeanNamesForType(type, false, false);
        if (candidates.length == 0) {
            throw new IllegalStateException(String.format(
                    "DeferX 已启用 (deferx.enabled=true)，但未找到可用的 %s Bean；%s",
                    label, hint
            ));
        }
        if (candidates.length == 1) {
            return candidates[0];
        }

        List<String> primaries = new ArrayList<>();
        if (beanFactory instanceof ConfigurableListableBeanFactory clbf) {
            for (String name : candidates) {
                if (clbf.containsBeanDefinition(name)) {
                    BeanDefinition bd = clbf.getBeanDefinition(name);
                    if (bd.isPrimary()) {
                        primaries.add(name);
                    }
                }
            }
        }
        if (primaries.size() == 1) {
            return primaries.get(0);
        }

        throw new IllegalStateException(String.format(
                "DeferX 找到多个候选 %s Bean %s（@Primary 候选: %s），无法唯一确定；%s",
                label, Arrays.toString(candidates), primaries, hint
        ));
    }

    /**
     * 递归解包 {@link DelegatingDataSource}，并防环检测。
     */
    static DataSource unwrapDelegating(DataSource dataSource) {
        DataSource current = dataSource;
        Map<DataSource, Boolean> visited = new IdentityHashMap<>();
        while (current instanceof DelegatingDataSource delegating) {
            if (visited.put(current, Boolean.TRUE) != null) {
                break;
            }
            DataSource target = delegating.getTargetDataSource();
            if (target == null) {
                break;
            }
            current = target;
        }
        return current;
    }
}
