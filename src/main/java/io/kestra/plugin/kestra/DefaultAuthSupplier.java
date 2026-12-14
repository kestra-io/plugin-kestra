package io.kestra.plugin.kestra;

import java.util.Optional;
import java.util.function.Supplier;

import io.kestra.core.runners.SDK;

import jakarta.annotation.Nullable;

/**
 * The default SDK authentication, looked up at most once.
 *
 * <p>
 * On the Enterprise Edition the lookup reads the namespace and then the tenant metastore, so resolving the URL and
 * the credentials from separate calls would pay for it twice. An SDK that is absent, or that reports no default
 * authentication at all, is reported as {@link Optional#empty()} rather than propagated as a null.
 */
final class DefaultAuthSupplier implements Supplier<Optional<SDK.Auth>> {
    static final String NO_CREDENTIALS_MESSAGE = "No Kestra API credentials found for this task. Set the `auth` property of the task, "
        + "or set default SDK credentials on the namespace or the tenant (Enterprise Edition) or with the `kestra.tasks.sdk.authentication` "
        + "configuration properties. To call a Kestra API that requires no authentication, set `auth.auto` to false. "
        + "See https://kestra.io/docs/configuration/sdk-credentials";

    private final SDK sdk;
    private Optional<SDK.Auth> resolved;

    DefaultAuthSupplier(@Nullable SDK sdk) {
        this.sdk = sdk;
    }

    @Override
    public Optional<SDK.Auth> get() {
        if (resolved == null) {
            resolved = Optional.ofNullable(sdk).map(SDK::defaultAuthentication).orElse(Optional.empty());
        }
        return resolved;
    }
}
