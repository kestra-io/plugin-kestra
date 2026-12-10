package io.kestra.plugin.kestra.ee.assets;

import java.io.IOException;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.internal.ApiException;
import io.kestra.sdk.model.AssetsControllerRunAssetOperationRequest;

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
    title = "Run an operation of an asset, such as destroying a deployment or checking it for drift",
    description = """
        Starts an operation a flow offers on the asset, as its page does: a new execution of that flow's revision, with the inputs of the execution that offered it.
        Requires ASSET UPDATE on the asset's namespace, ASSET DELETE too for a destructive operation such as `destroy`, and FLOW EXECUTE on the flow's namespace. Enterprise Edition only.
        The operation runs with the credentials of this task's `auth`, so its audit trail names that account rather than the person who started the flow.
        To check a deployment on a schedule, set the schedule on the deployment page or with the `driftCheck` property of its Deploy task instead: Kestra then runs the check itself.
        The task calls the Kestra API from the worker. Its default URL is usually the server's public one, which a worker behind a remapped port, a reverse proxy or an ingress may not reach: set `kestraUrl` to an address the worker reaches."""
)
@Plugin(
    examples = {
        @Example(
            title = "Check a deployment for drift every night.",
            full = true,
            code = """
                id: drift_check_gpdemo
                namespace: company.infra

                triggers:
                  - id: nightly
                    type: io.kestra.plugin.core.trigger.Schedule
                    cron: "0 6 * * *"

                tasks:
                  - id: check
                    type: io.kestra.plugin.kestra.ee.assets.RunAssetOperation
                    assetId: gpdemo
                    operation: drift-check
                """
        ),
        @Example(
            title = "Destroy each deployment of a namespace once its lease has expired, calling the API at an address the worker reaches.",
            full = true,
            code = """
                id: ttl_expired_namespace_company.infra
                namespace: system

                triggers:
                  - id: expired
                    type: io.kestra.plugin.ee.assets.TtlTrigger
                    on: EXPIRED
                    namespace: company.infra

                tasks:
                  - id: destroy
                    type: io.kestra.plugin.kestra.ee.assets.RunAssetOperation
                    kestraUrl: http://kestra:8080
                    assetId: "{{ trigger.asset.id }}"
                    operation: destroy
                """
        ),
        @Example(
            title = "Destroy a short-lived environment at the end of the week.",
            full = true,
            code = """
                id: destroy_preview_env
                namespace: company.infra

                triggers:
                  - id: friday_evening
                    type: io.kestra.plugin.core.trigger.Schedule
                    cron: "0 19 * * FRI"

                tasks:
                  - id: destroy
                    type: io.kestra.plugin.kestra.ee.assets.RunAssetOperation
                    assetId: preview-env
                    operation: destroy
                """
        )
    }
)
public class RunAssetOperation extends AbstractKestraTask implements RunnableTask<RunAssetOperation.Output> {
    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    @NotNull
    @Schema(title = "ID of the asset")
    @PluginProperty(group = "main")
    private Property<String> assetId;

    @NotNull
    @Schema(title = "Name of the operation", description = "An operation a flow offers on the asset: `drift-check` compares a deployment with its code, `destroy` removes what it provisioned.")
    @PluginProperty(group = "main")
    private Property<String> operation;

    @Schema(title = "Namespace of the flow offering the operation", description = "Only needed when several flows offer the operation on the asset.")
    @PluginProperty(group = "advanced")
    private Property<String> namespace;

    @Schema(title = "ID of the flow offering the operation", description = "Only needed when several flows offer the operation on the asset.")
    @PluginProperty(group = "advanced")
    private Property<String> flowId;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var kestraClient = kestraClient(runContext);
        var rAssetId = runContext.render(assetId).as(String.class)
            .orElseThrow(() -> new KestraRuntimeException("The assetId property rendered empty. Set it to the ID of the asset."));
        var rOperation = runContext.render(operation).as(String.class)
            .orElseThrow(() -> new KestraRuntimeException("The operation property rendered empty. Set it to an operation of the asset, such as drift-check."));
        var request = new AssetsControllerRunAssetOperationRequest()
            .name(rOperation)
            .namespace(runContext.render(namespace).as(String.class).orElse(null))
            .flowId(runContext.render(flowId).as(String.class).orElse(null));
        var rTenant = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());

        try {
            var started = kestraClient.assets().runAssetOperation(rAssetId, rTenant, request);
            runContext.logger().info("Started {} of asset '{}' in execution '{}'.", rOperation, rAssetId, started.getExecutionId());
            return Output.builder()
                .executionId(started.getExecutionId())
                .namespace(started.getNamespace())
                .flowId(started.getFlowId())
                .build();
        } catch (ApiException e) {
            if (UnknownTenant.in(e)) {
                throw UnknownTenant.error(rTenant, e);
            }
            if (e.getCode() == 404 || e.getCode() == 409) {
                throw new KestraRuntimeException("Cannot run %s on asset '%s': %s".formatted(rOperation, rAssetId, detail(e)), e);
            }
            if (e.getCode() == 401 || e.getCode() == 403) {
                throw new KestraRuntimeException(
                    "Cannot run %s on asset '%s': the server answered HTTP %d. The credentials need ASSET UPDATE on the asset's namespace, ASSET DELETE too for a destructive operation, and FLOW EXECUTE on the namespace of the flow offering it."
                        .formatted(rOperation, rAssetId, e.getCode()), e
                );
            }
            throw FailedAssetCall.error("run %s on".formatted(rOperation), rAssetId, e);
        }
    }

    private static String detail(ApiException e) {
        try {
            var detail = JSON_MAPPER.readTree(e.getResponseBody()).get("detail");
            if (detail != null && detail.isTextual()) {
                return detail.asText();
            }
        } catch (IOException | IllegalArgumentException ignored) {
            // not a problem document, the exception message is all there is
        }
        return e.getMessage();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "ID of the execution that runs the operation")
        private String executionId;

        @Schema(title = "Namespace of the flow the execution runs")
        private String namespace;

        @Schema(title = "ID of the flow the execution runs")
        private String flowId;
    }
}
