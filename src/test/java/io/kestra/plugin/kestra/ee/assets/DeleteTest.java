package io.kestra.plugin.kestra.ee.assets;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

import io.kestra.core.context.TestRunContextFactory;
import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.assets.Asset;
import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.property.Property;
import io.kestra.core.queues.DispatchQueueInterface;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.kestra.AbstractKestraEeContainerTest;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.internal.ApiException;

import io.micronaut.http.HttpStatus;
import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KestraTest
class DeleteTest extends AbstractKestraEeContainerTest {
    protected static final String NAMESPACE = "kestra.tests.assets.delete";

    @Inject
    TestRunContextFactory runContextFactory;

    @Inject
    DispatchQueueInterface<LogEntry> logQueue;

    @Test
    void defaultDelete() throws Exception {
        String assetId = IdUtils.create();

        kestraTestDataUtils.createAsset(assetId, "MY_ASSET_TYPE");

        Assertions.assertDoesNotThrow(() -> kestraTestDataUtils.getAsset(assetId));

        // Given
        Delete delete = Delete.builder()
            .id(io.kestra.plugin.core.kv.Set.class.getSimpleName())
            .type(io.kestra.plugin.core.kv.Set.class.getName())
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .assetId(Property.ofExpression("{{ inputs.assetId }}"))
            .build();

        final RunContext runContext = TestsUtils.mockRunContext(
            this.runContextFactory, delete, Map.of(
                "assetId", assetId
            )
        );

        // When
        delete.run(runContext);

        ApiException apiException = Assertions.assertThrows(ApiException.class, () -> kestraTestDataUtils.getAsset(assetId));
        assertThat(apiException.getCode()).isEqualTo(HttpStatus.NOT_FOUND.getCode());
    }

    @Test
    void existingAssetDeletedWithFlag() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        kestraTestDataUtils.createAsset(assetId, "MY_ASSET_TYPE");
        var delete = deleteTask(assetId)
            .failIfNotExists(Property.ofValue(false))
            .build();

        delete.run(TestsUtils.mockRunContext(runContextFactory, delete, Map.of()));

        var apiException = Assertions.assertThrows(ApiException.class, () -> kestraTestDataUtils.getAsset(assetId));
        assertThat(apiException.getCode()).isEqualTo(HttpStatus.NOT_FOUND.getCode());
        Awaitility.await()
            .during(Duration.ofMillis(500))
            .atMost(Duration.ofSeconds(2))
            .until(() -> logs.stream().noneMatch(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId)));
    }

    @Test
    void missingAssetAccepted() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        var delete = deleteTask(assetId)
            .failIfNotExists(Property.ofExpression("{{ inputs.failIfNotExists }}"))
            .build();

        delete.run(TestsUtils.mockRunContext(runContextFactory, delete, Map.of("failIfNotExists", false)));

        var warning = TestsUtils.awaitLog(logs, log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId));
        assertThat(warning.getMessage()).contains("does not exist");
        Awaitility.await()
            .during(Duration.ofMillis(500))
            .atMost(Duration.ofSeconds(2))
            .until(() -> logs.stream().filter(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId)).count() == 1);
    }

    @Test
    void missingAssetFailsByDefault() throws Exception {
        var assetId = IdUtils.create();
        var delete = deleteTask(assetId).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, delete, Map.of());

        assertThatThrownBy(() -> delete.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessageContaining("'%s'".formatted(assetId))
            .hasMessageContaining("failIfNotExists: false")
            .cause()
            .isInstanceOf(ApiException.class)
            .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(HttpStatus.NOT_FOUND.getCode()));
    }

    @Test
    void unknownTenantFails() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        var delete = deleteTask(assetId)
            .tenantId(Property.ofValue("unknown-tenant"))
            .failIfNotExists(Property.ofValue(false))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, delete, Map.of());

        assertThatThrownBy(() -> delete.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessage("Tenant 'unknown-tenant' does not exist. Check the tenantId property.")
            .cause()
            .isInstanceOf(ApiException.class)
            .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(HttpStatus.NOT_FOUND.getCode()));
        Awaitility.await()
            .during(Duration.ofMillis(500))
            .atMost(Duration.ofSeconds(2))
            .until(() -> logs.stream().noneMatch(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId)));
    }

    @Test
    void failedDeleteFails() {
        var assetId = IdUtils.create();
        var delete = deleteTask(assetId)
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue("wrong-password"))
                    .build()
            )
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, delete, Map.of());

        assertThatThrownBy(() -> delete.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessageContaining("Cannot delete asset '%s'".formatted(assetId))
            .hasMessageContaining("401")
            .hasMessageContaining("Check that the credentials can delete assets")
            .cause()
            .isInstanceOf(ApiException.class)
            .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(HttpStatus.UNAUTHORIZED.getCode()));
    }

    private Delete.DeleteBuilder<?, ?> deleteTask(String assetId) {
        return Delete.builder()
            .id(IdUtils.create())
            .type(Delete.class.getName())
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .assetId(Property.ofValue(assetId));
    }

    @Test
    void shouldDeleteAnAssetGivenAnIdWithSlashes() throws Exception {
        String assetId = "arn:aws:ec2:eu-west-1:123456789012:instance/i-" + IdUtils.create().toLowerCase();
        kestraTestDataUtils.createAsset(assetId, "MY_ASSET_TYPE");
        Delete delete = Delete.builder()
            .id(Delete.class.getSimpleName())
            .type(Delete.class.getName())
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .assetId(Property.ofValue(assetId))
            .build();

        delete.run(TestsUtils.mockRunContext(this.runContextFactory, delete, Map.of()));

        assertThat(kestraTestDataUtils.assetExists(Asset.normalizeId(assetId))).isFalse();
    }
}
