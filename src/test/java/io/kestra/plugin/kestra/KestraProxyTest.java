package io.kestra.plugin.kestra;

import java.net.Proxy;
import java.util.Base64;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.kestra.flows.List;
import io.kestra.plugin.kestra.triggers.ScheduleMonitor;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class KestraProxyTest {
    private static final String PROXY_USER = "proxy-user";
    private static final String PROXY_PASSWORD = "proxy-s3cret-pw";
    private static final String UNREACHABLE_KESTRA = "http://kestra.invalid:8080";

    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration.ProxyConfigurationBuilder proxy(int port) {
        return ProxyConfiguration.builder()
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port));
    }

    private static ProxyConfiguration proxy(int port, String password) {
        return proxy(port).username(Property.ofValue(PROXY_USER)).password(Property.ofValue(password)).build();
    }

    private static AbstractKestraTask.Auth kestraBasicAuth() {
        return AbstractKestraTask.Auth.builder()
            .username(Property.ofValue("kestra-user"))
            .password(Property.ofValue("kestra-pw"))
            .build();
    }

    private static List task(ProxyConfiguration proxy) {
        return List.builder()
            .id(IdUtils.create())
            .type(List.class.getName())
            .kestraUrl(Property.ofValue(UNREACHABLE_KESTRA))
            .tenantId(Property.ofValue("main"))
            .namespace(Property.ofValue("company.team"))
            .auth(kestraBasicAuth())
            .proxy(proxy)
            .build();
    }

    private static ScheduleMonitor monitor(ProxyConfiguration proxy) {
        return ScheduleMonitor.builder()
            .id(IdUtils.create())
            .type(ScheduleMonitor.class.getName())
            .kestraUrl(Property.ofValue(UNREACHABLE_KESTRA))
            .tenantId(Property.ofValue("main"))
            .auth(AbstractKestraTrigger.Auth.builder()
                .username(Property.ofValue("kestra-user"))
                .password(Property.ofValue("kestra-pw"))
                .build())
            .proxy(proxy)
            .build();
    }

    private static String chainedMessages(Throwable error) {
        var messages = new StringBuilder();
        for (var cause = error; cause != null; cause = cause.getCause()) {
            messages.append(cause.getMessage()).append('\n');
        }
        return messages.toString();
    }

    @Test
    void taskShouldReachKestraThroughAnAuthenticatingProxy() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "[]")) {
            var output = task(proxy(proxy.port(), PROXY_PASSWORD)).run(runContextFactory.of());

            assertThat(output.getFlows().size(), is(0));
            assertThat(proxy.forwarded(), greaterThanOrEqualTo(1));
            // Kestra's own credentials are untouched by the proxy credentials
            var kestraBasic = "Basic " + Base64.getEncoder().encodeToString("kestra-user:kestra-pw".getBytes());
            assertThat(proxy.targetAuthorizations(), hasItem(kestraBasic));
        }
    }

    @Test
    void taskShouldWorkWithoutAnExplicitProxyType() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "[]")) {
            var configuration = proxy(proxy.port()).username(Property.ofValue(PROXY_USER)).password(Property.ofValue(PROXY_PASSWORD)).build();

            task(configuration).run(runContextFactory.of());

            assertThat(proxy.forwarded(), greaterThanOrEqualTo(1));
        }
    }

    @Test
    void taskShouldFailOnWrongProxyCredentialsWithoutLeakingThem() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "[]")) {
            var error = assertThrows(Exception.class, () -> task(proxy(proxy.port(), "wrong-pw-value")).run(runContextFactory.of()));

            var messages = chainedMessages(error);
            assertThat(messages, containsString("407"));
            assertThat(messages, not(containsString("wrong-pw-value")));
            assertThat(proxy.challenges(), greaterThanOrEqualTo(1));
            assertThat(proxy.forwarded(), is(0));
        }
    }

    @Test
    void scheduleMonitorShouldReachKestraThroughAnAuthenticatingProxy() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "{\"results\":[],\"total\":0}")) {
            var output = monitor(proxy(proxy.port(), PROXY_PASSWORD)).runChecks(runContextFactory.of());

            assertThat(output.getData().size(), is(0));
            assertThat(proxy.forwarded(), greaterThanOrEqualTo(1));
            var kestraBasic = "Basic " + Base64.getEncoder().encodeToString("kestra-user:kestra-pw".getBytes());
            assertThat(proxy.targetAuthorizations(), hasItem(kestraBasic));
        }
    }

    @Test
    void scheduleMonitorShouldWorkWithoutAnExplicitProxyType() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "{\"results\":[],\"total\":0}")) {
            var configuration = proxy(proxy.port()).username(Property.ofValue(PROXY_USER)).password(Property.ofValue(PROXY_PASSWORD)).build();

            monitor(configuration).runChecks(runContextFactory.of());

            assertThat(proxy.forwarded(), greaterThanOrEqualTo(1));
        }
    }

    @Test
    void scheduleMonitorShouldFailOnWrongProxyCredentialsWithoutLeakingThem() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "{\"results\":[],\"total\":0}")) {
            var error = assertThrows(Exception.class, () -> monitor(proxy(proxy.port(), "wrong-pw-value")).runChecks(runContextFactory.of()));

            var messages = chainedMessages(error);
            assertThat(messages, containsString("407"));
            assertThat(messages, not(containsString("wrong-pw-value")));
            assertThat(proxy.challenges(), greaterThanOrEqualTo(1));
            assertThat(proxy.forwarded(), is(0));
        }
    }

    @Test
    void triggerSdkClientShouldReachKestraThroughAnAuthenticatingProxy() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "[]")) {
            var client = monitor(proxy(proxy.port(), PROXY_PASSWORD)).kestraClient(runContextFactory.of());

            assertThat(client.flows().listFlowsByNamespace("company.team", "main").size(), is(0));
            assertThat(proxy.forwarded(), greaterThanOrEqualTo(1));
        }
    }

    @Test
    void scheduleMonitorShouldReportTheResponseBodyOnAnErrorStatus() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, 500, "search backend exploded")) {
            var error = assertThrows(IllegalStateException.class, () -> monitor(proxy(proxy.port(), PROXY_PASSWORD)).runChecks(runContextFactory.of()));

            assertThat(error.getMessage(), containsString("Triggers search returned HTTP 500: search backend exploded"));
        }
    }

    @Test
    void scheduleMonitorShouldReportAnEmptySearchBody() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, "")) {
            var error = assertThrows(IllegalStateException.class, () -> monitor(proxy(proxy.port(), PROXY_PASSWORD)).runChecks(runContextFactory.of()));

            assertThat(error.getMessage(), containsString("Triggers search returned an empty body (HTTP 200)"));
        }
    }

    @Test
    void scheduleMonitorShouldReportARedirectAsAnErrorStatus() throws Exception {
        try (var proxy = new InProcessAuthProxy(PROXY_USER, PROXY_PASSWORD, 302, "moved elsewhere")) {
            var error = assertThrows(IllegalStateException.class, () -> monitor(proxy(proxy.port(), PROXY_PASSWORD)).runChecks(runContextFactory.of()));

            assertThat(error.getMessage(), containsString("Triggers search returned HTTP 302: moved elsewhere"));
        }
    }

    @Test
    void shouldRejectASocksProxy() {
        var configuration = proxy(1080).type(Property.ofValue(Proxy.Type.SOCKS)).build();

        var taskError = assertThrows(IllegalArgumentException.class, () -> task(configuration).kestraClient(runContextFactory.of()));
        var monitorError = assertThrows(IllegalArgumentException.class, () -> monitor(configuration).runChecks(runContextFactory.of()));

        assertThat(taskError.getMessage(), containsString("only HTTP proxies are supported"));
        assertThat(monitorError.getMessage(), containsString("only HTTP proxies are supported"));
    }

    @Test
    void shouldRequireAPortWhenAnAddressIsSet() {
        var configuration = ProxyConfiguration.builder().address(Property.ofValue("127.0.0.1")).build();

        var error = assertThrows(IllegalArgumentException.class, () -> task(configuration).kestraClient(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("`proxy.port` is required"));
    }

    @Test
    void shouldRequireUsernameAndPasswordTogether() {
        var configuration = proxy(3128).username(Property.ofValue(PROXY_USER)).build();

        var error = assertThrows(IllegalArgumentException.class, () -> task(configuration).kestraClient(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("must be set together"));
    }

    @Test
    void shouldIgnoreAProxyWithoutAnAddress() throws Exception {
        var configuration = ProxyConfiguration.builder().build();

        assertThat(KestraProxies.resolve(runContextFactory.of(Map.of()), configuration).isPresent(), is(false));
        assertThat(KestraProxies.resolve(runContextFactory.of(Map.of()), null).isPresent(), is(false));
    }
}
