package io.kestra.plugin.kestra.ee.assets;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.kestra.AbstractKestraTask;

import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KestraTest
class RunDeploymentOperationTest {
    @Inject
    private RunContextFactory runContextFactory;

    private HttpServer server;
    private final AtomicReference<String> request = new AtomicReference<>();
    private volatile int status;
    private volatile String body;

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            request.set(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath());
            var bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", status == 200 ? "application/json" : "application/problem+json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private RunDeploymentOperation task(RunDeploymentOperation.Operation operation) {
        return RunDeploymentOperation.builder()
            .id("check")
            .type(RunDeploymentOperation.class.getName())
            .kestraUrl(Property.ofValue("http://127.0.0.1:" + server.getAddress().getPort()))
            .auth(AbstractKestraTask.Auth.builder().auto(Property.ofValue(false)).build())
            .tenantId(Property.ofValue("main"))
            .assetId(Property.ofValue("gpdemo-1"))
            .operation(Property.ofValue(operation))
            .build();
    }

    @Test
    void shouldOutputTheExecutionTheServerStarted() throws Exception {
        status = 200;
        body = "{\"executionId\":\"exec1\",\"namespace\":\"company.infra\",\"flowId\":\"deploy\"}";

        var output = task(RunDeploymentOperation.Operation.DRIFT_CHECK).run(runContextFactory.of());

        assertThat(request.get()).isEqualTo("POST /api/v1/main/assets/gpdemo-1/operations/DRIFT_CHECK");
        assertThat(output.getExecutionId()).isEqualTo("exec1");
        assertThat(output.getNamespace()).isEqualTo("company.infra");
        assertThat(output.getFlowId()).isEqualTo("deploy");
    }

    @Test
    void shouldFailWithTheServerReasonWhenTheDeploymentCannotRunTheOperation() {
        status = 409;
        body = "{\"title\":\"Conflict\",\"status\":409,\"detail\":\"The deployment 'gpdemo-1' is destroyed.\"}";

        assertThatThrownBy(() -> task(RunDeploymentOperation.Operation.DESTROY).run(runContextFactory.of()))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessage("Cannot run DESTROY on deployment 'gpdemo-1': The deployment 'gpdemo-1' is destroyed.");
    }
}
