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
class RunAssetOperationTest {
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
            request.set(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath() + " " + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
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

    private RunAssetOperation task(String operation) {
        return RunAssetOperation.builder()
            .id("check")
            .type(RunAssetOperation.class.getName())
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

        var output = task("drift-check").run(runContextFactory.of());

        assertThat(request.get()).isEqualTo("POST /api/v1/main/assets/gpdemo-1/operations/run {\"name\":\"drift-check\"}");
        assertThat(output.getExecutionId()).isEqualTo("exec1");
        assertThat(output.getNamespace()).isEqualTo("company.infra");
        assertThat(output.getFlowId()).isEqualTo("deploy");
    }

    @Test
    void shouldFailWithTheServerReasonWhenTheDeploymentCannotRunTheOperation() {
        status = 409;
        body = "{\"title\":\"Conflict\",\"status\":409,\"detail\":\"The asset 'gpdemo-1' is destroyed.\"}";

        assertThatThrownBy(() -> task("destroy").run(runContextFactory.of()))
            .isInstanceOf(KestraRuntimeException.class)
            .hasMessage("Cannot run destroy on asset 'gpdemo-1': The asset 'gpdemo-1' is destroyed.");
    }
}
