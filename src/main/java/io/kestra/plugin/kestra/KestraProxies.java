package io.kestra.plugin.kestra;

import java.net.Proxy;
import java.util.Optional;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.sdk.internal.ProxyConfig;

/**
 * Maps the user-facing {@code proxy} property to what the Kestra SDK and the core HTTP client expect.
 * Error messages never contain the proxy password.
 */
final class KestraProxies {
    private KestraProxies() {
    }

    /** Validated proxy settings; {@code httpConfiguration} is the same proxy with an explicit {@code HTTP} type. */
    record Resolved(ProxyConfig sdk, ProxyConfiguration httpConfiguration) {
    }

    static Optional<Resolved> resolve(RunContext runContext, ProxyConfiguration proxy) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return Optional.empty();
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).filter(address -> !address.isBlank());
        if (rAddress.isEmpty()) {
            return Optional.empty();
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rType == Proxy.Type.SOCKS) {
            throw new IllegalArgumentException("Unsupported `proxy.type` SOCKS: only HTTP proxies are supported, set `proxy.type` to HTTP or remove it");
        }

        var rPort = runContext.render(proxy.getPort()).as(Integer.class)
            .orElseThrow(() -> new IllegalArgumentException("`proxy.port` is required when `proxy.address` is set"));
        var rUsername = runContext.render(proxy.getUsername()).as(String.class).filter(username -> !username.isEmpty());
        var rPassword = runContext.render(proxy.getPassword()).as(String.class).filter(password -> !password.isEmpty());
        if (rUsername.isPresent() != rPassword.isPresent()) {
            throw new IllegalArgumentException("`proxy.username` and `proxy.password` must be set together");
        }

        ProxyConfig sdkProxy;
        try {
            sdkProxy = rUsername.isPresent()
                ? ProxyConfig.of(rAddress.get(), rPort, rUsername.get(), rPassword.get())
                : ProxyConfig.of(rAddress.get(), rPort);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid `proxy` configuration: " + e.getMessage());
        }

        // Core HttpClient rejects the default DIRECT type when an address is set
        var httpConfiguration = proxy.toBuilder().type(Property.ofValue(Proxy.Type.HTTP)).build();
        return Optional.of(new Resolved(sdkProxy, httpConfiguration));
    }
}
