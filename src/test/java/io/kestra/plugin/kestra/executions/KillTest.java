package io.kestra.plugin.kestra.executions;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.Test;
import org.testcontainers.shaded.org.awaitility.Awaitility;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.models.tasks.common.FetchOutput;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.Await;
import io.kestra.plugin.kestra.AbstractKestraOssContainerTest;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.model.ApiLightExecution;
import io.kestra.sdk.model.FlowWithSource;
import io.kestra.sdk.model.StateType;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class KillTest extends AbstractKestraOssContainerTest {
    @Inject
    protected RunContextFactory runContextFactory;

    protected static final String NAMESPACE = "kestra.tests.executions.kill";

    @Test
    void shouldKillCurrentExecution() throws Exception {
        RunContext runContext = runContextFactory.of();

        // Create a flow for testing
        FlowWithSource flow = kestraTestDataUtils.createRandomizedPauseFlow(NAMESPACE);

        // Create an execution for a given flow
        kestraTestDataUtils.createRandomizedExecution(flow.getId(), flow.getNamespace());

        // Query the execution
        var beforeExecution = queryExecution(flow.getId());
        Awaitility.await().until(checkExecutionState(beforeExecution.getId(), StateType.PAUSED));

        Kill killTask = Kill.builder()
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .executionId(Property.ofValue(beforeExecution.getId()))
            .propagateKill(Property.ofValue(false))
            .build();

        VoidOutput output = killTask.run(runContext);

        assertThat(output, is(nullValue()));

        // Check the execution is killed
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(beforeExecution.getId(), StateType.KILLED));

        var afterExecution = kestraTestDataUtils.getExecution(beforeExecution.getId());

        assertThat(
            afterExecution.getState().getCurrent(),
            in(new StateType[] { StateType.RESTARTED, StateType.RUNNING, StateType.KILLED })
        );
    }

    @Test
    void shouldKillExecutionWithPropagation() throws Exception {
        RunContext runContext = runContextFactory.of();

        // Create sub flow for testing
        FlowWithSource subFlow = kestraTestDataUtils.createRandomizedPauseFlow(NAMESPACE);

        FlowWithSource parentFlow = kestraTestDataUtils.createRandomizedSubFlow(NAMESPACE, subFlow.getId());

        // Create an execution for a given flow
        kestraTestDataUtils.createRandomizedExecution(parentFlow.getId(), parentFlow.getNamespace());

        // Query the executions
        var parentExecution = queryExecution(parentFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(parentExecution.getId(), StateType.RUNNING));
        var subExecution = queryExecution(subFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(subExecution.getId(), StateType.PAUSED));

        // Kill the parent execution without propagate the kill to sub execution
        Kill killTask = Kill.builder()
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .executionId(Property.ofValue(parentExecution.getId()))
            .propagateKill(Property.ofValue(true))
            .build();

        VoidOutput output = killTask.run(runContext);

        assertThat(output, is(nullValue()));

        Awaitility.await()
            .atMost(Duration.ofSeconds(5))
            .until(checkExecutionState(parentExecution.getId(), StateType.KILLED));
        var afterSubExecution = kestraTestDataUtils.getExecution(subExecution.getId());

        assertThat(afterSubExecution.getState().getCurrent(), is(StateType.KILLED));
    }

    @Test
    void shouldKillExecutionWithoutPropagation() throws Exception {
        RunContext runContext = runContextFactory.of();

        // Create sub flow for testing
        FlowWithSource subFlow = kestraTestDataUtils.createRandomizedPauseFlow(NAMESPACE);

        FlowWithSource parentFlow = kestraTestDataUtils.createRandomizedSubFlow(NAMESPACE, subFlow.getId());

        // Create an execution for a given flow
        kestraTestDataUtils.createRandomizedExecution(parentFlow.getId(), parentFlow.getNamespace());

        // Query the executions
        var parentExecution = queryExecution(parentFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(parentExecution.getId(), StateType.RUNNING));
        var subExecution = queryExecution(subFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(subExecution.getId(), StateType.PAUSED));

        // Kill the parent execution without propagate the kill to sub execution
        Kill killTask = Kill.builder()
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .executionId(Property.ofValue(parentExecution.getId()))
            .propagateKill(Property.ofValue(false))
            .build();

        VoidOutput output = killTask.run(runContext);

        assertThat(output, is(nullValue()));

        // Since kestra 2.0 the parent only leaves KILLING once all its task runs are terminal,
        // so it stays KILLING while the non-propagated sub execution is still paused.
        Awaitility.await()
            .atMost(Duration.ofSeconds(5))
            .until(checkExecutionState(parentExecution.getId(), StateType.KILLING));
        assertThat(kestraTestDataUtils.getExecution(subExecution.getId()).getState().getCurrent(), is(StateType.PAUSED));

        // With the propagateKill is false, after kill the parent execution the sub execution is still
        // paused and can be resumed to continue the execution.
        kestraTestDataUtils.resumeExecution(subExecution.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(() ->
            {
                StateType state = kestraTestDataUtils.getExecution(subExecution.getId()).getState().getCurrent();
                return state == StateType.RESTARTED || state == StateType.RUNNING || state == StateType.SUCCESS;
            });

        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(checkExecutionState(parentExecution.getId(), StateType.KILLED));
    }

    @Test
    void shouldKillSpecificExecution() throws Exception {
        RunContext runContext = runContextFactory.of();

        // Create sub flow for testing
        FlowWithSource subFlow = kestraTestDataUtils.createRandomizedPauseFlow(NAMESPACE);

        FlowWithSource parentFlow = kestraTestDataUtils.createRandomizedSubFlow(NAMESPACE, subFlow.getId());

        // Create an execution for a given flow
        kestraTestDataUtils.createRandomizedExecution(parentFlow.getId(), parentFlow.getNamespace());

        // Query the executions
        var parentExecution = queryExecution(parentFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(parentExecution.getId(), StateType.RUNNING));
        var subExecution = queryExecution(subFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(subExecution.getId(), StateType.PAUSED));

        // Kill the sub execution
        Kill killTask = Kill.builder()
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .executionId(Property.ofValue(subExecution.getId()))
            .propagateKill(Property.ofValue(true))
            .build();

        VoidOutput output = killTask.run(runContext);

        assertThat(output, is(nullValue()));

        Awaitility.await()
            .during(Duration.ofSeconds(2))
            .until(checkExecutionState(subExecution.getId(), StateType.KILLED));
        // Killing only the subflow execution is a failure transmitted to the parent, which nobody killed (kestra-io/kestra#21395)
        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(checkExecutionState(parentExecution.getId(), StateType.FAILED));
    }

    @Test
    void shouldWaitUntilExecutionIsKilled() throws Exception {
        RunContext runContext = runContextFactory.of();

        FlowWithSource flow = kestraTestDataUtils.createRandomizedPauseFlow(NAMESPACE);
        kestraTestDataUtils.createRandomizedExecution(flow.getId(), flow.getNamespace());

        var beforeExecution = queryExecution(flow.getId());
        Awaitility.await().until(checkExecutionState(beforeExecution.getId(), StateType.PAUSED));

        Kill killTask = Kill.builder()
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .executionId(Property.ofValue(beforeExecution.getId()))
            .propagateKill(Property.ofValue(false))
            .wait(Property.ofValue(true))
            .build();

        VoidOutput output = killTask.run(runContext);

        assertThat(output, is(nullValue()));
        // No Awaitility here: with wait enabled the execution is already terminal on return.
        assertThat(
            kestraTestDataUtils.getExecution(beforeExecution.getId()).getState().getCurrent(),
            is(StateType.KILLED)
        );
    }

    @Test
    void shouldFailWhenWaitTimesOut() throws Exception {
        RunContext runContext = runContextFactory.of();

        FlowWithSource subFlow = kestraTestDataUtils.createRandomizedPauseFlow(NAMESPACE);
        FlowWithSource parentFlow = kestraTestDataUtils.createRandomizedSubFlow(NAMESPACE, subFlow.getId());
        kestraTestDataUtils.createRandomizedExecution(parentFlow.getId(), parentFlow.getNamespace());

        var parentExecution = queryExecution(parentFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(parentExecution.getId(), StateType.RUNNING));
        var subExecution = queryExecution(subFlow.getId());
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(checkExecutionState(subExecution.getId(), StateType.PAUSED));

        // Without propagation the parent stays KILLING while the sub execution is paused.
        Kill killTask = Kill.builder()
            .kestraUrl(Property.ofValue(KESTRA_URL))
            .auth(
                AbstractKestraTask.Auth.builder()
                    .username(Property.ofValue(USERNAME))
                    .password(Property.ofValue(PASSWORD))
                    .build()
            )
            .tenantId(Property.ofValue(TENANT_ID))
            .executionId(Property.ofValue(parentExecution.getId()))
            .propagateKill(Property.ofValue(false))
            .wait(Property.ofValue(true))
            .waitTimeout(Property.ofValue(Duration.ofSeconds(1)))
            .build();

        IllegalStateException exception = assertThrows(IllegalStateException.class, () -> killTask.run(runContext));
        assertThat(exception.getMessage(), containsString("did not reach a terminal state"));
    }

    private ApiLightExecution queryExecution(String flowId) throws Exception {
        RunContext runContext = runContextFactory.of();

        return Await.until(() ->
        {
            try {
                Query searchTask = Query.builder()
                    .kestraUrl(Property.ofValue(KESTRA_URL))
                    .auth(
                        AbstractKestraTask.Auth.builder()
                            .username(Property.ofValue(USERNAME))
                            .password(Property.ofValue(PASSWORD))
                            .build()
                    )
                    .tenantId(Property.ofValue(TENANT_ID))
                    .namespace(Property.ofValue(NAMESPACE))
                    .flowId(Property.ofValue(flowId))
                    .size(Property.ofValue(10))
                    .fetchType(Property.ofValue(io.kestra.core.models.tasks.common.FetchType.FETCH))
                    .build();

                FetchOutput output = searchTask.run(runContext);
                if (output.getRows().isEmpty())
                    return null;

                var row = output.getRows().getFirst();
                if (row instanceof ArrayList<?> arrayList && !arrayList.isEmpty()) {
                    return (ApiLightExecution) arrayList.getFirst();
                }
                return null;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, Duration.ofMillis(200), Duration.ofSeconds(5));
    }

    private Callable<Boolean> checkExecutionState(String executionId, StateType stateType) {
        return () -> kestraTestDataUtils.getExecution(executionId).getState().getCurrent() == stateType;
    }
}
