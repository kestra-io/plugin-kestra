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
import io.kestra.sdk.model.DeploymentOperationServiceOperation;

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
    title = "Destroy a deployment or check it for drift",
    description = """
        Starts the operation the deployment page offers as Destroy or Check now: a new execution of the flow that last applied the deployment, with that apply's inputs.
        Requires ASSET UPDATE on the deployment's namespace and FLOW EXECUTE on the flow's namespace. Enterprise Edition only."""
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
                    type: io.kestra.plugin.kestra.ee.assets.RunDeploymentOperation
                    assetId: gpdemo
                    operation: DRIFT_CHECK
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
                    type: io.kestra.plugin.kestra.ee.assets.RunDeploymentOperation
                    assetId: preview-env
                    operation: DESTROY
                """
        )
    }
)
public class RunDeploymentOperation extends AbstractKestraTask implements RunnableTask<RunDeploymentOperation.Output> {
    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    @NotNull
    @Schema(title = "ID of the deployment asset")
    @PluginProperty(group = "main")
    private Property<String> assetId;

    @NotNull
    @Schema(title = "Operation to run", description = "`DRIFT_CHECK` compares the deployment with its code; `DESTROY` removes what it provisioned.")
    @PluginProperty(group = "main")
    private Property<Operation> operation;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var kestraClient = kestraClient(runContext);
        var rAssetId = runContext.render(assetId).as(String.class)
            .orElseThrow(() -> new KestraRuntimeException("The assetId property rendered empty. Set it to the ID of the deployment."));
        var rOperation = runContext.render(operation).as(Operation.class)
            .orElseThrow(() -> new KestraRuntimeException("The operation property rendered empty. Set it to DRIFT_CHECK or DESTROY."));
        var rTenant = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());

        try {
            var started = kestraClient.assets().runDeploymentOperation(rAssetId, DeploymentOperationServiceOperation.fromValue(rOperation.name()), rTenant);
            runContext.logger().info("Started {} of deployment '{}' in execution '{}'.", rOperation, rAssetId, started.getExecutionId());
            return Output.builder()
                .executionId(started.getExecutionId())
                .namespace(started.getNamespace())
                .flowId(started.getFlowId())
                .build();
        } catch (ApiException e) {
            if (UnknownTenant.in(e)) {
                throw UnknownTenant.error(rTenant, e);
            }
            if (e.getCode() == 409) {
                throw new KestraRuntimeException("Cannot run %s on deployment '%s': %s".formatted(rOperation, rAssetId, detail(e)), e);
            }
            if (e.getCode() == 401 || e.getCode() == 403) {
                throw new KestraRuntimeException(
                    "Cannot run %s on deployment '%s': the server answered HTTP %d. The credentials need ASSET UPDATE on the deployment's namespace and FLOW EXECUTE on the namespace of the flow that deploys it."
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

    public enum Operation {
        DRIFT_CHECK,
        DESTROY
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
