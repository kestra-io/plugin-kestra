package io.kestra.plugin.kestra.ee.assets;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.sdk.internal.ApiException;

final class UnknownTenant {
    private UnknownTenant() {
    }

    // An unknown tenant also answers 404; only its body says "Unknown tenant".
    static boolean in(ApiException e) {
        return e.getCode() == 404 && e.getResponseBody() != null && e.getResponseBody().contains("Unknown tenant");
    }

    static KestraRuntimeException error(String tenant, ApiException cause) {
        return new KestraRuntimeException("Tenant '%s' does not exist. Check the tenantId property.".formatted(tenant), cause);
    }
}
