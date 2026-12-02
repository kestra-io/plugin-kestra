package io.kestra.plugin.kestra.ee.assets;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.sdk.internal.ApiException;

final class FailedAssetCall {
    private FailedAssetCall() {
    }

    static KestraRuntimeException error(String action, String id, ApiException cause) {
        var hint = cause.getCode() == 401 || cause.getCode() == 403
            ? "Check that the credentials can %s assets in this tenant.".formatted(action)
            : "Run the task again, and check the Kestra server logs if it keeps failing.";
        return new KestraRuntimeException(
            "Cannot %s asset '%s': the server answered HTTP %d. %s".formatted(action, id, cause.getCode(), hint), cause
        );
    }
}
