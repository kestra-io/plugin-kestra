package io.kestra.plugin.kestra.executions;

import java.time.Duration;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.KestraClient;
import io.kestra.sdk.internal.ApiException;
import io.kestra.sdk.model.StateType;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Kill a running execution",
    description = "Terminates a non-finished execution and, by default, propagates the kill to child executions. Use on active states; already terminated executions are not affected."
)
@Plugin(
    examples = {
        @Example(
            title = "Kill the current execution with propagation to child executions",
            full = true,
            code = """
                id: conditional-kill-flow
                namespace: company.team

                inputs:
                  - id: shouldKill
                    type: boolean
                    defaults: false

                tasks:
                  - id: subflow
                    type: io.kestra.plugin.core.flow.Subflow
                    flowId: child
                    namespace: company.team
                    wait: false
                  - id: kill
                    type: io.kestra.plugin.kestra.executions.Kill
                    runIf: "{{ inputs.shouldKill == true }}"
                    executionId: "{{ execution.id }}"
                    propagateKill: true
                    auth:
                      username: "{{ secret('KESTRA_USERNAME') }}"
                      password: "{{ secret('KESTRA_PASSWORD') }}"
                """
        ),
        @Example(
            title = "Kill a specific execution by ID. Use \"{{ execution.id }}\" to kill the current execution.",
            full = true,
            code = """
                id: kill-specific-execution
                namespace: company.team

                tasks:
                  - id: kill_execution
                    type: io.kestra.plugin.kestra.executions.Kill
                    executionId: "{{ vars.targetExecutionId }}"
                    propagateKill: false
                    kestraUrl: http://localhost:8080
                    auth:
                      username: "{{ secret('KESTRA_USERNAME') }}"
                      password: "{{ secret('KESTRA_PASSWORD') }}"
                """
        ),
        @Example(
            title = "Kill an execution, wait until it is killed, then delete it",
            full = true,
            code = """
                id: kill-and-delete-execution
                namespace: company.team

                tasks:
                  - id: kill
                    type: io.kestra.plugin.kestra.executions.Kill
                    executionId: "{{ vars.targetExecutionId }}"
                    wait: true
                    auth:
                      username: "{{ secret('KESTRA_USERNAME') }}"
                      password: "{{ secret('KESTRA_PASSWORD') }}"
                  - id: delete
                    type: io.kestra.plugin.kestra.executions.Delete
                    executionId: "{{ vars.targetExecutionId }}"
                    auth:
                      username: "{{ secret('KESTRA_USERNAME') }}"
                      password: "{{ secret('KESTRA_PASSWORD') }}"
                """
        )
    }
)
public class Kill extends AbstractKestraTask implements RunnableTask<VoidOutput> {
    private static final Duration POLL_INTERVAL = Duration.ofMillis(500);
    private static final Duration DEFAULT_MAX_DURATION = Duration.ofMinutes(1);

    @Schema(
        title = "Execution ID to kill",
        description = "ID of the execution to kill; use `{{ execution.id }}` for the current one."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> executionId;

    @Schema(
        title = "Propagate kill to child executions",
        description = "Defaults to true. When true, also kills subflow executions."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> propagateKill = Property.ofValue(true);

    @Schema(
        title = "Wait for the execution to be killed",
        description = """
            Defaults to false. When true, polls the execution until it reaches a terminal state, usually KILLED, \
            so a following Delete task does not run too early."""
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> wait = Property.ofValue(false);

    @Schema(
        title = "Maximum wait duration",
        description = "Maximum time to wait for a terminal state when `wait` is true. Defaults to `PT1M`."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Duration> maxDuration = Property.ofValue(DEFAULT_MAX_DURATION);

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        boolean rPropagateKill = runContext.render(this.propagateKill).as(Boolean.class).orElse(true);
        var rWait = runContext.render(this.wait).as(Boolean.class).orElse(false);
        String rTenantId = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());
        String rExecutionId = runContext.render(this.executionId).as(String.class).orElseThrow();
        var rMaxDuration = runContext.render(this.maxDuration).as(Duration.class).orElse(DEFAULT_MAX_DURATION);

        runContext
            .logger()
            .info("Killing execution {} with propagateKill={}, wait={}", rExecutionId, rPropagateKill, rWait);
        KestraClient kestraClient = kestraClient(runContext);

        kestraClient.executions().killExecution(rExecutionId, rTenantId, rPropagateKill);

        if (rWait) {
            awaitTermination(runContext, kestraClient, rExecutionId, rTenantId, rMaxDuration);
        }

        runContext.logger().debug("Successfully killed execution {}", rExecutionId);

        return null;
    }

    private void awaitTermination(RunContext runContext, KestraClient kestraClient, String executionId, String tenantId, Duration maxDuration)
        throws ApiException, InterruptedException {
        var deadline = System.nanoTime() + maxDuration.toNanos();
        while (true) {
            var state = kestraClient.executions().execution(executionId, tenantId).getState().getCurrent();
            if (isTerminated(state)) {
                runContext.logger().info("Execution {} reached terminal state {}", executionId, state);
                return;
            }

            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException(
                    "Execution %s is still %s after %s. Increase maxDuration, or set propagateKill to true if child executions are still running."
                        .formatted(executionId, state, maxDuration)
                );
            }

            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    static boolean isTerminated(StateType state) {
        return State.Type.terminatedTypes().stream().anyMatch(type -> type.name().equals(state.name()));
    }
}
