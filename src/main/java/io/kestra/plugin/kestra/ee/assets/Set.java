package io.kestra.plugin.kestra.ee.assets;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.api.AssetsApi;
import io.kestra.sdk.internal.ApiException;
import io.kestra.sdk.model.Asset;
import io.kestra.sdk.model.AssetsControllerApiAsset;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@Getter
@NoArgsConstructor
@Schema(
    title = "Create an asset, or update it with failIfExists false",
    description = """
        Creates an asset for the current tenant with the provided ID, type, display name, description, and metadata.
        By default the task fails when the asset already exists; with `failIfExists: false` it updates the existing asset instead."""
)
@Plugin(
    examples = {
        @Example(
            title = "Create an asset with some metadata, or update it when it already exists.",
            full = true,
            code = """
                id: asset_set
                namespace: company.team

                tasks:
                  - id: upsert_asset
                    type: io.kestra.plugin.kestra.ee.assets.Set
                    failIfExists: false
                    namespace: "assets.data"
                    assetId: "customers_by_country"
                    assetType: "TABLE"
                    displayName: "Customers by Country"
                    assetDescription: "A table showing the number of customers by country."
                    metadata:
                        system: "{{ outputs.task.system }}"
                        database: "my-project"
                        schema: "analytics"
                        name: "customers_by_country"
                """
        )
    }
)
public class Set extends AbstractKestraTask implements RunnableTask<VoidOutput> {
    @Schema(
        title = "Namespace for the asset"
    )
    @PluginProperty(group = "connection")
    private Property<String> namespace;

    @NotNull
    @Schema(
        title = "Asset ID"
    )
    @PluginProperty(group = "main")
    private Property<String> assetId;

    @NotNull
    @Schema(
        title = "Asset type"
    )
    @PluginProperty(group = "main")
    private Property<String> assetType;

    @Schema(
        title = "Asset display name"
    )
    @PluginProperty(group = "advanced")
    private Property<String> displayName;

    @Schema(
        title = "Asset description"
    )
    @PluginProperty(group = "advanced")
    private Property<String> assetDescription;

    @Schema(
        title = "Asset metadata"
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> metadata;

    @Schema(
        title = "Fail if the asset already exists",
        description = """
            Defaults to `true`: the task fails when an asset with the same ID already exists.
            Set it to `false` to update the existing asset instead: the given fields replace the stored ones, omitted fields keep their stored values, metadata is merged key by key, and a warning lists the metadata keys whose stored value changes."""
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    private Property<Boolean> failIfExists = Property.ofValue(true);

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var assets = kestraClient(runContext).assets();

        Asset asset = new Asset()
            .namespace(runContext.render(namespace).as(String.class).orElse(null))
            .id(
                runContext.render(assetId).as(String.class)
                    .orElseThrow(() -> new KestraRuntimeException("The assetId property rendered empty. Set it to the ID of the asset."))
            )
            .type(
                runContext.render(assetType).as(String.class)
                    .orElseThrow(() -> new KestraRuntimeException("The assetType property rendered empty. Set it to the type of the asset."))
            )
            .displayName(runContext.render(displayName).as(String.class).orElse(null))
            .description(runContext.render(assetDescription).as(String.class).orElse(null))
            .metadata(runContext.render(metadata).asMap(String.class, Object.class));
        var rTenant = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());
        var rFailIfExists = runContext.render(failIfExists).as(Boolean.class).orElse(true);
        var body = JacksonMapper.ofYaml().writeValueAsString(asset);

        if (rFailIfExists) {
            try {
                assets.createAsset(rTenant, body);
            } catch (ApiException e) {
                if (UnknownTenant.in(e)) {
                    throw UnknownTenant.error(rTenant, e);
                }
                if (e.getCode() == 409) {
                    throw new KestraRuntimeException(
                        "Asset '%s' already exists. Set failIfExists: false to update it.".formatted(asset.getId()), e
                    );
                }
                throw e;
            }
            return null;
        }

        var existing = find(assets, asset.getId(), rTenant);
        if (existing.isEmpty()) {
            try {
                assets.createAsset(rTenant, body);
            } catch (ApiException e) {
                throw e.getCode() == 409 ? changedWhileRunning(asset.getId(), e) : e;
            }
            return null;
        }

        warnOnDifferingMetadata(runContext, asset, existing.get());
        try {
            assets.updateAsset(asset.getId(), rTenant, body);
        } catch (ApiException e) {
            throw switch (e.getCode()) {
                case 404 -> changedWhileRunning(asset.getId(), e);
                case 423 -> new KestraRuntimeException(
                    "Asset '%s' is locked, so it cannot be updated. Wait for the lock to be released, then run the task again.".formatted(asset.getId()), e
                );
                default -> e;
            };
        }
        runContext.logger().info("Updated existing asset '{}'.", asset.getId());

        return null;
    }

    private static KestraRuntimeException changedWhileRunning(String id, ApiException cause) {
        return new KestraRuntimeException(
            "Asset '%s' was created or deleted by someone else while Set ran. Run the task again.".formatted(id), cause
        );
    }

    private static Optional<AssetsControllerApiAsset> find(AssetsApi assets, String id, String tenant) {
        try {
            return Optional.of(assets.asset(id, tenant, false));
        } catch (ApiException e) {
            if (UnknownTenant.in(e)) {
                throw UnknownTenant.error(tenant, e);
            }
            if (e.getCode() == 404) {
                return Optional.empty();
            }
            var action = e.getCode() == 401 || e.getCode() == 403
                ? "Check that the credentials can read assets in this tenant."
                : "Run the task again, and check the Kestra server logs if it keeps failing.";
            throw new KestraRuntimeException(
                "Cannot read asset '%s' before updating it: the server answered HTTP %d. %s".formatted(id, e.getCode(), action), e
            );
        }
    }

    // The server may store a value in another type ("1" as 1), so both sides take the same YAML round trip.
    private static void warnOnDifferingMetadata(RunContext runContext, Asset requested, AssetsControllerApiAsset stored) {
        if (stored.getMetadata() == null) {
            return;
        }
        try {
            var wanted = normalize(requested.getMetadata());
            var current = normalize(stored.getMetadata());
            var differing = wanted.keySet().stream()
                .filter(key -> current.containsKey(key) && !Objects.equals(wanted.get(key), current.get(key)))
                .sorted()
                .toList();
            if (!differing.isEmpty()) {
                runContext.logger().warn("Asset '{}' already exists with different values for metadata keys {}; they are updated.", requested.getId(), differing);
            }
        } catch (JsonProcessingException e) {
            runContext.logger().debug("Could not compare the metadata of asset '{}'.", requested.getId(), e);
        }
    }

    private static Map<String, Object> normalize(Map<String, Object> metadata) throws JsonProcessingException {
        var mapper = JacksonMapper.ofYaml();
        return mapper.readValue(mapper.writeValueAsString(metadata), new TypeReference<>() {
        });
    }
}
