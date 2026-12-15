package io.kestra.plugin.kestra.flows;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.KestraClient;
import io.kestra.sdk.model.Flow;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "List flows in a namespace",
    description = "Retrieves flows for the given namespace; defaults to the current flow namespace when unset."
)
@Plugin(
    examples = {
        @Example(
            title = "List flows in the current namespace",
            full = true,
            code = """
                id: list_current_namespace_flows
                namespace: company.team.myflow

                tasks:
                  - id: list_flows
                    type: io.kestra.plugin.kestra.flows.List
                    kestraUrl: http://localhost:8080
                    auth:
                      username: admin@kestra.io # pass your Kestra username as secret or KV pair
                      password: "{{ secret('KESTRA_PASSWORD') }}" # pass your Kestra password as secret or KV pair
                """
        ),
        @Example(
            title = "List flows in a specific namespace",
            full = true,
            code = """
                id: list_specific_namespace_flows
                namespace: company.team.admin

                tasks:
                  - id: list_dev_flows
                    type: io.kestra.plugin.kestra.flows.List
                    kestraUrl: https://my-ee-instance.io
                    auth:
                      username: admin@kestra.io # pass your Kestra username as secret or KV pair
                      password: "{{ secret('KESTRA_PASSWORD') }}" # pass your Kestra password as secret or KV pair
                    namespace: dev.flows
                    tenantId: myorganization
                """
        ),
        @Example(
            title = "List flows through an HTTP proxy that requires Basic authentication",
            full = true,
            code = """
                id: list_flows_through_proxy
                namespace: company.team.admin

                tasks:
                  - id: list_flows
                    type: io.kestra.plugin.kestra.flows.List
                    kestraUrl: https://my-ee-instance.io
                    auth:
                      username: admin@kestra.io
                      password: "{{ secret('KESTRA_PASSWORD') }}"
                    proxy:
                      address: proxy.example.com
                      port: 3128
                      username: "{{ secret('PROXY_USERNAME') }}"
                      password: "{{ secret('PROXY_PASSWORD') }}"
                """
        )
    }
)
public class List extends AbstractKestraTask implements RunnableTask<List.Output> {

    @Schema(title = "Namespace to list", description = "Defaults to the current flow namespace when null.")
    @PluginProperty(group = "source")
    private Property<String> namespace;

    @Override
    public List.Output run(RunContext runContext) throws Exception {
        String ns = runContext.render(namespace).as(String.class).orElseGet(() -> runContext.flowInfo().namespace());
        String tId = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());

        KestraClient kestraClient = kestraClient(runContext);
        java.util.List<Flow> flows = kestraClient.flows().listFlowsByNamespace(ns, tId);

        return Output.builder()
            .flows(flows)
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "A list of Kestra flows found"
        )
        private java.util.List<Flow> flows;
    }
}
