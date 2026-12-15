package io.kestra.plugin.kestra;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Optional;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.SDK;
import io.kestra.sdk.KestraClient;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@NoArgsConstructor
@ToString
@EqualsAndHashCode
@Getter
public abstract class AbstractKestraTrigger extends AbstractTrigger {
    private static final String DEFAULT_KESTRA_URL = "http://localhost:8080";
    private static final String KESTRA_URL_TEMPLATE = "{{ kestra.url }}";

    @Schema(
        title = "Override Kestra API endpoint",
        description = """
            URL used for calls to the Kestra API. When null, falls back to the `url` configured alongside the default SDK authentication (Namespace or Tenant level, Enterprise edition), then renders `{{ kestra.url }}` from configuration; if still empty, defaults to http://localhost:8080. Trailing slashes are stripped before use.
            """
    )
    @PluginProperty(group = "connection")
    private Property<String> kestraUrl;

    @Schema(
        title = "Select API authentication",
        description = "Use either an API token or HTTP Basic (username/password); do not provide both."
    )
    @PluginProperty(group = "connection")
    private Auth auth;

    @Schema(
        title = "Proxy for calls to the Kestra API",
        description = """
            HTTP proxy used to reach the Kestra API, with optional Basic authentication (`username` and `password`, set together). Only HTTP proxies are supported: `type: SOCKS` is rejected, and `type` can be left out. Requires `address` and `port`. When unset, no proxy is used, except that `ScheduleMonitor` follows the JVM proxy properties when the server sets `kestra.tasks.http.use-system-proxy: true`."""
    )
    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    @Schema(title = "Override target tenant", description = "Tenant identifier applied to API calls; defaults to the current execution tenant.")
    @Setter
    @PluginProperty(group = "connection")
    protected Property<String> tenantId;

    /** Resolves both from a single default-authentication lookup, which reads the namespace and tenant metastores on the Enterprise Edition. */
    protected Connection resolveConnection(RunContext runContext) throws IllegalVariableEvaluationException {
        DefaultAuthSupplier defaultAuth = defaultAuth(runContext);
        return new Connection(resolveKestraUrl(runContext, defaultAuth), resolveAuthorizationHeader(runContext, defaultAuth));
    }

    /** The validated proxy as a core HTTP client configuration, for calls that do not go through the SDK. */
    protected Optional<ProxyConfiguration> resolveHttpProxy(RunContext runContext) throws IllegalVariableEvaluationException {
        return KestraProxies.resolve(runContext, proxy).map(KestraProxies.Resolved::httpConfiguration);
    }

    protected record Connection(String baseUrl, String authorizationHeader) {
    }

    private String resolveKestraUrl(RunContext runContext, DefaultAuthSupplier defaultAuth) throws IllegalVariableEvaluationException {
        String raw = runContext.render(kestraUrl).as(String.class)
            .or(() -> defaultAuth.get().flatMap(SDK.Auth::url).filter(url -> !url.isBlank()))
            .orElseGet(() ->
            {
                try {
                    return runContext.render(KESTRA_URL_TEMPLATE);
                } catch (IllegalVariableEvaluationException e) {
                    return DEFAULT_KESTRA_URL;
                }
            });
        return raw.trim().replaceAll("/+$", "");
    }

    private DefaultAuthSupplier defaultAuth(RunContext runContext) throws IllegalVariableEvaluationException {
        boolean useAutoAuth = auth == null || runContext.render(auth.auto).as(Boolean.class).orElse(Boolean.TRUE);
        return new DefaultAuthSupplier(useAutoAuth ? runContext.sdk() : null);
    }

    private String resolveAuthorizationHeader(RunContext runContext, DefaultAuthSupplier defaultAuth) throws IllegalVariableEvaluationException {
        if (auth != null) {
            if (auth.apiToken != null && (auth.username != null || auth.password != null)) {
                throw new IllegalArgumentException("Cannot use both API Token authentication and HTTP Basic authentication");
            }
            var rApiToken = runContext.render(auth.apiToken).as(String.class).orElse(null);
            if (rApiToken != null) {
                return "Bearer " + rApiToken;
            }
            var maybeUsername = runContext.render(auth.username).as(String.class);
            var maybePassword = runContext.render(auth.password).as(String.class);
            if (maybeUsername.isPresent() && maybePassword.isPresent()) {
                return "Basic " + Base64.getEncoder().encodeToString(
                    (maybeUsername.get() + ":" + maybePassword.get()).getBytes(StandardCharsets.UTF_8)
                );
            }
            if (maybeUsername.isPresent() || maybePassword.isPresent()) {
                throw new IllegalArgumentException("Both username and password are required for HTTP Basic authentication");
            }
            if (runContext.render(auth.auto).as(Boolean.class).orElse(Boolean.TRUE)) {
                return sdkAuthToHeader(defaultAuth);
            }
            return null;
        }
        return sdkAuthToHeader(defaultAuth);
    }

    private String sdkAuthToHeader(DefaultAuthSupplier defaultAuth) {
        var autoAuth = defaultAuth.get();
        if (autoAuth.isEmpty()) {
            return null;
        }
        if (autoAuth.get().apiToken().isPresent()) {
            return "Bearer " + autoAuth.get().apiToken().get();
        }
        if (autoAuth.get().username().isPresent() && autoAuth.get().password().isPresent()) {
            return "Basic " + Base64.getEncoder().encodeToString(
                (autoAuth.get().username().get() + ":" + autoAuth.get().password().get()).getBytes(StandardCharsets.UTF_8)
            );
        }
        return null;
    }

    protected KestraClient kestraClient(RunContext runContext) throws IllegalVariableEvaluationException {
        DefaultAuthSupplier defaultAuth = defaultAuth(runContext);
        var normalizedUrl = resolveKestraUrl(runContext, defaultAuth);

        runContext.logger().info("Kestra URL: {}", normalizedUrl);

        var builder = KestraClient.builder();
        builder.url(normalizedUrl);
        KestraProxies.resolve(runContext, proxy).ifPresent(resolved -> builder.proxy(resolved.sdk()));
        if (auth != null) {
            if (auth.apiToken != null && (auth.username != null || auth.password != null)) {
                throw new IllegalArgumentException("Cannot use both API Token authentication and HTTP Basic authentication");
            }

            var rApiToken = runContext.render(auth.apiToken).as(String.class).orElse(null);
            if (rApiToken != null) {
                builder.tokenAuth(rApiToken);
                return builder.build();
            }

            var maybeUsername = runContext.render(auth.username).as(String.class);
            var maybePassword = runContext.render(auth.password).as(String.class);
            if (maybeUsername.isPresent() && maybePassword.isPresent()) {
                builder.basicAuth(maybeUsername.get(), maybePassword.get());
                return builder.build();
            }

            if (maybeUsername.isPresent() || maybePassword.isPresent()) {
                throw new IllegalArgumentException("Both username and password are required for HTTP Basic authentication");
            }

            Optional<SDK.Auth> autoAuth = defaultAuth.get();
            if (autoAuth.isPresent()) {
                if (autoAuth.get().apiToken().isPresent()) {
                    return builder.tokenAuth(autoAuth.get().apiToken().get()).build();
                }
                if (autoAuth.get().username().isPresent() && autoAuth.get().password().isPresent()) {
                    return builder.basicAuth(autoAuth.get().username().get(), autoAuth.get().password().get()).build();
                }
            }

            if (runContext.render(auth.auto).as(Boolean.class).orElse(Boolean.TRUE)) {
                throw new IllegalArgumentException("No authentication method provided. Set 'auth.auto' to false to call a Kestra API that requires no authentication.");
            }

            return builder.noAuth().build();
        } else {
            // try automatic authentication
            Optional<SDK.Auth> autoAuth = defaultAuth.get();
            if (autoAuth.isPresent()) {
                if (autoAuth.get().apiToken().isPresent()) {
                    return builder.tokenAuth(autoAuth.get().apiToken().get()).build();
                }
                if (autoAuth.get().username().isPresent() && autoAuth.get().password().isPresent()) {
                    return builder.basicAuth(autoAuth.get().username().get(), autoAuth.get().password().get()).build();
                }
            }
        }
        return builder.build();
    }

    @Builder
    @Getter
    public static class Auth {
        @Schema(title = "API token for bearer auth")
        @PluginProperty(group = "connection", secret = true)
        private Property<String> apiToken;

        @Schema(title = "Username for HTTP Basic auth")
        @PluginProperty(secret = true, group = "connection")
        private Property<String> username;

        @Schema(title = "Password for HTTP Basic auth")
        @PluginProperty(group = "connection", secret = true)
        private Property<String> password;

        @Schema(
            title = "Automatically retrieve credentials from Kestra's configuration if available",
            description = """
                The default configuration can be configured globally inside the Kestra configuration file:
                - Set `kestra.tasks.sdk.authentication.api-token` to use an API token
                - Set `kestra.tasks.sdk.authentication.username` and `kestra.tasks.sdk.authentication.password` for HTTP basic authentication
                - Set `kestra.tasks.sdk.authentication.url` to also default the Kestra API endpoint (see `kestraUrl` above)
                The Enterprise edition also provides setting a default configuration at the Namespace or Tenant level by an administrator. Set to false to also opt out of the default URL, and to call a Kestra API that requires no authentication when no credentials are set either."""
        )
        @Builder.Default
        @PluginProperty(group = "advanced")
        private Property<Boolean> auto = Property.ofValue(Boolean.TRUE);
    }
}
