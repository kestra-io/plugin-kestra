package io.kestra.plugin.kestra.ee.assets;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.awaitility.Awaitility;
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
import io.kestra.sdk.model.AssetsControllerApiAsset;
import io.kestra.sdk.model.AssetsControllerAssetLockRequest;

import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KestraTest
class SetTest extends AbstractKestraEeContainerTest {
    protected static final String NAMESPACE = "kestra.tests.assets.set";

    @Inject
    TestRunContextFactory runContextFactory;

    @Inject
    DispatchQueueInterface<LogEntry> logQueue;

    @Test
    void defaultSet() throws Exception {
        // Given
        Set set = Set.builder()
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
            .namespace(Property.ofExpression("{{ inputs.namespace }}"))
            .assetId(Property.ofExpression("{{ inputs.assetId }}"))
            .assetType(Property.ofExpression("{{ inputs.assetType }}"))
            .displayName(Property.ofExpression("{{ inputs.displayName }}"))
            .assetDescription(Property.ofExpression("{{ inputs.assetDescription }}"))
            .metadata(Property.ofExpression("{{ inputs.metadata }}"))
            .build();

        String assetId = IdUtils.create();
        String assetType = "MY_ASSET_TYPE";
        String displayName = "My Asset Name";
        String description = "My Asset Description";
        Map<String, String> metadata = Map.of(
            "system", "my-system",
            "database", "my-project",
            "schema", "analytics",
            "name", "customers_by_country"
        );
        final RunContext runContext = TestsUtils.mockRunContext(
            this.runContextFactory, set, Map.of(
                "namespace", NAMESPACE,
                "assetId", assetId,
                "assetType", assetType,
                "displayName", displayName,
                "assetDescription", description,
                "metadata", metadata
            )
        );

        // When
        set.run(runContext);

        AssetsControllerApiAsset asset = kestraTestDataUtils.getAsset(assetId);
        assertThat(asset.getId()).isEqualTo(assetId);
        assertThat(asset.getType()).isEqualTo(assetType);
        assertThat(asset.getDisplayName()).isEqualTo(displayName);
        assertThat(asset.getDescription()).isEqualTo(description);
        assertThat(asset.getMetadata()).isEqualTo(metadata);
    }

    @Test
    void setTwiceUpdates() throws Exception {
        var assetId = IdUtils.create();
        Map<String, Object> metadata = Map.of("system", "my-system", "schema", "analytics");
        var first = setTask(assetId)
            .displayName(Property.ofValue("My Asset"))
            .assetDescription(Property.ofValue("My description"))
            .metadata(Property.ofValue(metadata))
            .build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));

        var second = setTask(assetId)
            .displayName(Property.ofValue("My Asset"))
            .assetDescription(Property.ofValue("My description"))
            .metadata(Property.ofValue(metadata))
            .failIfExists(Property.ofExpression("{{ inputs.failIfExists }}"))
            .build();
        second.run(TestsUtils.mockRunContext(runContextFactory, second, Map.of("failIfExists", false)));

        var asset = kestraTestDataUtils.getAsset(assetId);
        assertThat(asset.getNamespace()).isEqualTo(NAMESPACE);
        assertThat(asset.getType()).isEqualTo("MY_ASSET_TYPE");
        assertThat(asset.getDisplayName()).isEqualTo("My Asset");
        assertThat(asset.getDescription()).isEqualTo("My description");
        assertThat(asset.getMetadata()).isEqualTo(metadata);
    }

    @Test
    void updateMergesMetadata() throws Exception {
        var assetId = IdUtils.create();
        var first = setTask(assetId)
            .displayName(Property.ofValue("First"))
            .assetDescription(Property.ofValue("desc1"))
            .metadata(Property.ofValue(Map.of("a", "1", "b", "1", "c", "3")))
            .build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));
        var stored = kestraTestDataUtils.getAsset(assetId).getMetadata();

        var update = setTask(assetId)
            .failIfExists(Property.ofValue(false))
            .metadata(Property.ofValue(Map.of("b", "changed")))
            .build();
        update.run(TestsUtils.mockRunContext(runContextFactory, update, Map.of()));

        var asset = kestraTestDataUtils.getAsset(assetId);
        assertThat(asset.getMetadata()).containsOnlyKeys("a", "b", "c");
        assertThat(asset.getMetadata()).containsEntry("a", stored.get("a"));
        assertThat(asset.getMetadata()).containsEntry("b", "changed");
        assertThat(asset.getMetadata()).containsEntry("c", stored.get("c"));
        assertThat(asset.getDisplayName()).isEqualTo("First");
        assertThat(asset.getDescription()).isEqualTo("desc1");
    }

    @Test
    void warnsOnDifferingMetadata() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        var first = setTask(assetId)
            .metadata(Property.ofValue(Map.of("b", "1")))
            .build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));

        var update = setTask(assetId)
            .failIfExists(Property.ofValue(false))
            .metadata(Property.ofValue(Map.of("b", "changed", "d", "4")))
            .build();
        update.run(TestsUtils.mockRunContext(runContextFactory, update, Map.of()));

        TestsUtils.awaitLog(logs, log -> log.getLevel() == Level.INFO && log.getMessage().contains("Updated existing asset '%s'".formatted(assetId)));
        assertThat(logs)
            .filteredOn(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId))
            .singleElement()
            .satisfies(warning -> assertThat(warning.getMessage()).contains("metadata keys [b];"));
        assertThat(kestraTestDataUtils.getAsset(assetId).getMetadata()).containsEntry("b", "changed");
    }

    @Test
    void noWarningOnSameMetadata() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        Map<String, Object> metadata = Map.of(
            "a", "1",
            "i", 2,
            "f", 1.5,
            "flag", true,
            "n", Map.of("k", "v")
        );
        var first = setTask(assetId)
            .metadata(Property.ofValue(metadata))
            .build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));

        var again = setTask(assetId)
            .failIfExists(Property.ofValue(false))
            .metadata(Property.ofValue(metadata))
            .build();
        again.run(TestsUtils.mockRunContext(runContextFactory, again, Map.of()));

        TestsUtils.awaitLog(logs, log -> log.getLevel() == Level.INFO && log.getMessage().contains("Updated existing asset '%s'".formatted(assetId)));
        assertThat(logs).noneMatch(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId));
    }

    @Test
    void failIfExists() throws Exception {
        var assetId = IdUtils.create();
        var first = setTask(assetId)
            .displayName(Property.ofValue("First"))
            .build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));

        var again = setTask(assetId)
            .displayName(Property.ofValue("Second"))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, again, Map.of());

        assertThatThrownBy(() -> again.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessageContaining("'%s'".formatted(assetId))
            .hasMessageContaining("failIfExists: false")
            .cause()
            .isInstanceOf(ApiException.class)
            .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(409));
        assertThat(kestraTestDataUtils.getAsset(assetId).getDisplayName()).isEqualTo("First");
    }

    @Test
    void lockedAssetFails() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        var first = setTask(assetId).metadata(Property.ofValue(Map.of("a", "1"))).build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));
        // The server lets a user update an asset under their own manual lock, so an execution holds this one.
        var flow = kestraTestDataUtils.createRandomizedFlow(NAMESPACE);
        var execution = kestraTestDataUtils.getKestraClient().executions().createExecution(
            TENANT_ID, flow.getNamespace(), flow.getId(), null, false, null, null, null, null
        );
        kestraTestDataUtils.getKestraClient().assets().lockAsset(
            assetId, TENANT_ID, new AssetsControllerAssetLockRequest().ttl("PT10M").executionId(execution.getId())
        );

        var update = setTask(assetId)
            .failIfExists(Property.ofValue(false))
            .displayName(Property.ofValue("Changed"))
            .metadata(Property.ofValue(Map.of("a", "2")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, update, Map.of());

        assertThatThrownBy(() -> update.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessageContaining("'%s'".formatted(assetId))
            .hasMessageContaining("locked")
            .cause()
            .isInstanceOf(ApiException.class)
            .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(423));
        Awaitility.await()
            .during(Duration.ofMillis(500))
            .atMost(Duration.ofSeconds(2))
            .until(() -> logs.stream().noneMatch(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId)));
    }

    @Test
    void failedReadFails() throws Exception {
        var assetId = IdUtils.create();
        var set = setTask(assetId)
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue("wrong-password"))
                    .build()
            )
            .failIfExists(Property.ofValue(false))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, set, Map.of());

        assertThatThrownBy(() -> set.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessageContaining("Cannot read asset '%s'".formatted(assetId))
            .hasMessageContaining("401")
            .hasMessageContaining("Check that the credentials can read assets");
        assertThat(kestraTestDataUtils.assetExists(assetId)).isFalse();
    }

    @Test
    void failedCreateFails() {
        var assetId = IdUtils.create();
        var set = setTask(assetId)
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue("wrong-password"))
                    .build()
            )
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, set, Map.of());

        assertThatThrownBy(() -> set.run(runContext))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessageContaining("Cannot create asset '%s'".formatted(assetId))
            .hasMessageContaining("401")
            .hasMessageContaining("Check that the credentials can create assets")
            .cause()
            .isInstanceOf(ApiException.class)
            .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(401));
        assertThat(kestraTestDataUtils.assetExists(assetId)).isFalse();
    }

    @Test
    void updatePathCreatesMissing() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        logQueue.addListener(logs::add);
        var assetId = IdUtils.create();
        Map<String, Object> metadata = Map.of("system", "my-system", "schema", "analytics");
        var set = setTask(assetId)
            .failIfExists(Property.ofValue(false))
            .displayName(Property.ofValue("My Asset"))
            .assetDescription(Property.ofValue("My description"))
            .metadata(Property.ofValue(metadata))
            .build();

        set.run(TestsUtils.mockRunContext(runContextFactory, set, Map.of()));

        var asset = kestraTestDataUtils.getAsset(assetId);
        assertThat(asset.getNamespace()).isEqualTo(NAMESPACE);
        assertThat(asset.getType()).isEqualTo("MY_ASSET_TYPE");
        assertThat(asset.getDisplayName()).isEqualTo("My Asset");
        assertThat(asset.getDescription()).isEqualTo("My description");
        assertThat(asset.getMetadata()).isEqualTo(metadata);
        Awaitility.await()
            .during(Duration.ofMillis(500))
            .atMost(Duration.ofSeconds(2))
            .until(() -> logs.stream().noneMatch(log -> log.getLevel() == Level.WARN && log.getMessage().contains(assetId)));
    }

    @Test
    void unknownTenantFails() throws Exception {
        for (var failIfExists : java.util.List.of(true, false)) {
            var set = setTask(IdUtils.create())
                .tenantId(Property.ofValue("unknown-tenant"))
                .failIfExists(Property.ofValue(failIfExists))
                .build();
            var runContext = TestsUtils.mockRunContext(runContextFactory, set, Map.of());

            assertThatThrownBy(() -> set.run(runContext))
                .as("failIfExists: %s", failIfExists)
                .isInstanceOf(KestraRuntimeException.class)
                .hasMessage("Tenant 'unknown-tenant' does not exist. Check the tenantId property.")
                .cause()
                .isInstanceOf(ApiException.class)
                .satisfies(cause -> assertThat(((ApiException) cause).getCode()).isEqualTo(404));
        }
    }

    @Test
    void omittedNamespaceKept() throws Exception {
        var assetId = IdUtils.create();
        var first = setTask(assetId)
            .namespace(Property.ofValue("ns.a"))
            .build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));

        var update = setTask(assetId)
            .namespace(null)
            .failIfExists(Property.ofValue(false))
            .displayName(Property.ofValue("Changed"))
            .build();
        update.run(TestsUtils.mockRunContext(runContextFactory, update, Map.of()));

        var asset = kestraTestDataUtils.getAsset(assetId);
        assertThat(asset.getNamespace()).isEqualTo("ns.a");
        assertThat(asset.getDisplayName()).isEqualTo("Changed");
    }

    @Test
    void shouldCreateThenUpdateAnAssetGivenAnIdWithSlashes() throws Exception {
        var assetId = "arn:aws:ec2:eu-west-1:123456789012:instance/i-" + IdUtils.create().toLowerCase();
        var first = setTask(assetId).displayName(Property.ofValue("First")).build();
        first.run(TestsUtils.mockRunContext(runContextFactory, first, Map.of()));

        var update = setTask(assetId)
            .failIfExists(Property.ofValue(false))
            .displayName(Property.ofValue("Changed"))
            .build();
        update.run(TestsUtils.mockRunContext(runContextFactory, update, Map.of()));

        var asset = kestraTestDataUtils.getAsset(Asset.normalizeId(assetId));
        assertThat(asset.getDisplayName()).isEqualTo("Changed");
        assertThat(asset.getMetadata()).containsEntry(Asset.FULL_ID_METADATA_KEY, assetId);
    }

    private Set.SetBuilder<?, ?> setTask(String assetId) {
        return Set.builder()
            .id(IdUtils.create())
            .type(Set.class.getName())
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .namespace(Property.ofValue(NAMESPACE))
            .assetId(Property.ofValue(assetId))
            .assetType(Property.ofValue("MY_ASSET_TYPE"));
    }
}
