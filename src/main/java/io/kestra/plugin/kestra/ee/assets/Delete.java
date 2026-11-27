package io.kestra.plugin.kestra.ee.assets;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.internal.ApiException;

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
    title = "Delete an asset by ID",
    description = "Removes an asset in the current tenant using its identifier; requires delete permissions on assets."
)
@Plugin(
    examples = {
        @Example(
            title = "Delete an asset.",
            full = true,
            code = """
                id: asset_delete
                namespace: company.team

                tasks:
                  - id: delete_asset
                    type: io.kestra.plugin.kestra.ee.assets.Delete
                    assetId: "customers_by_country"
                """
        ),
        @Example(
            title = "Delete an asset that may already be gone, for example in a cleanup flow that runs more than once.",
            full = true,
            code = """
                id: asset_cleanup
                namespace: company.team

                tasks:
                  - id: delete_asset
                    type: io.kestra.plugin.kestra.ee.assets.Delete
                    assetId: "customers_by_country"
                    failIfNotExists: false
                """
        )
    }
)
public class Delete extends AbstractKestraTask implements RunnableTask<VoidOutput> {
    @NotNull
    @Schema(
        title = "Asset ID to delete"
    )
    @PluginProperty(group = "main")
    private Property<String> assetId;

    @Schema(
        title = "Fail if the asset does not exist",
        description = """
            Defaults to `true`: the task fails when the asset does not exist.
            Set it to `false` to accept a missing asset: the task logs a warning and succeeds."""
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    private Property<Boolean> failIfNotExists = Property.ofValue(true);

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var kestraClient = kestraClient(runContext);
        var rAssetId = runContext.render(assetId).as(String.class)
            .orElseThrow(() -> new KestraRuntimeException("The assetId property rendered empty. Set it to the ID of the asset to delete."));
        var rTenant = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());
        var rFailIfNotExists = runContext.render(failIfNotExists).as(Boolean.class).orElse(true);

        try {
            kestraClient.assets().deleteAsset(rAssetId, rTenant);
        } catch (ApiException e) {
            if (e.getCode() != 404) {
                throw e;
            }
            // An unknown tenant also answers 404; only its body says "Unknown tenant".
            if (e.getResponseBody() != null && e.getResponseBody().contains("Unknown tenant")) {
                throw new KestraRuntimeException("Tenant '%s' does not exist. Check the tenantId property.".formatted(rTenant), e);
            }
            if (rFailIfNotExists) {
                throw new KestraRuntimeException(
                    "Asset '%s' does not exist. Set failIfNotExists: false to accept a missing asset.".formatted(rAssetId), e
                );
            }
            runContext.logger().warn("Asset '{}' does not exist, nothing was deleted.", rAssetId);
        }

        return null;
    }
}
