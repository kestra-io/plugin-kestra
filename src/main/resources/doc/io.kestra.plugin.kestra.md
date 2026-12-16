# How to use the Kestra plugin

Interact with a Kestra instance — manage executions, flows, logs, namespaces, and triggers — from within a Kestra flow.

## Authentication

Set `kestraUrl` to the target instance URL. Authenticate via `auth.apiToken` (Bearer token), or `auth.username` and `auth.password` (Basic auth). Set `auth.auto: true` (default) to automatically use the current instance's credentials when running inside Kestra itself, or `auth.auto: false` with no credentials to call a Kestra API that requires no authentication. For multi-tenant instances, set `tenantId`. To go through an HTTP proxy, set `proxy` (`address`, `port`, and optionally `username` and `password` for Basic auth; `type` is `HTTP` or can be omitted, SOCKS is not supported). Store secrets in [secrets](https://kestra.io/docs/concepts/secret) and set connection properties on each task.

Timeouts: set `connectTimeout` and `readTimeout` (ISO-8601 durations, must be positive) on any task. When `readTimeout` is unset the task `timeout` is used, and when neither is set there is no read limit (Kestra SDK 2.0.5 and later).

## Tasks

### Dashboards

`dashboards.Export` exports a dashboard's chart data to file(s) — optionally set `dashboardId` (defaults to the tenant's default dashboard) and `chartId` (defaults to every non-Markdown chart). Set `format` (default `CSV`, also supports `ION`) and optionally override `startDate`/`endDate`. The output includes `files`, a map of chart id to exported file URI.

### Executions

`executions.Count` counts executions matching optional filters — filter by `namespaces`, `flowId`, `states`, `startDate`, `endDate`, or `expression`. The output includes `count`.

`executions.Query` searches executions — filter by `namespace`, `flowId`, `states`, `labels`, `startDate`, `endDate`, `timeRange`, and more. Control paging with `page` and `size` (default 10). Set `fetchType` (default `STORE`) to control output. The output includes `size` and `uri`.

`executions.Delete` deletes a terminated execution — set `executionId` (required). Set `deleteLogs`, `deleteMetrics`, and `deleteStorage` to control what is cleaned up (all default `true`).

`executions.Kill` kills a running execution — set `executionId` (required). Set `propagateKill: false` to prevent cascading (default `true`).

`executions.Resume` resumes a paused execution — set `executionId`. Optionally pass `inputs`.

### Flows

`flows.List` lists flows in a namespace — optionally filter by `namespace`.

`flows.Export` exports flows as a ZIP archive — optionally filter by `namespace` and `labels`. The output includes `flowsZip` (URI).

`flows.ExportById` exports specific flows by `flows` (list of `{namespace, id}` objects). The output includes `flowsZip` (URI).

### Logs

`logs.Fetch` fetches execution logs to internal storage — optionally filter by `namespace`, `flowId`, `executionId`, `tasksId`, and `level` (default `INFO`). The output includes `size` and `uri`.

### Namespaces

`namespaces.List` lists namespaces — optionally filter by `prefix`, paginate with `page` and `size` (default 10). Set `existingOnly: true` to exclude empty namespaces (default `false`). The output includes `namespaces`.

`namespaces.NamespacesWithFlows` lists distinct namespaces that contain flows — optionally filter by `prefix`. The output includes `namespaces`.

### Triggers

`triggers.Toggle` enables or disables a trigger — set `flowId`, `namespace`, `trigger`, and `enabled` (default `false`).

## Triggers

`triggers.ScheduleMonitor` polls for unhealthy schedule triggers — filter by `namespace` and `flowId`. Set `allowedDelay` (default 1 minute) and optionally `maxExecutionDuration` or `maxExecutionInterval`. The polling `interval` defaults to 60 seconds. It calls Kestra through the core HTTP client: JVM proxy properties such as `-Dhttps.proxyHost` apply only when `kestra.tasks.http.use-system-proxy` is `true`, so set `proxy` explicitly otherwise, and add the Kestra host to `kestra.tasks.http.allowed-list` when one is configured.

## Enterprise Edition tasks

`ee/assets.Set` creates an asset — set `assetId` and `assetType` (both required). Optionally set `namespace`, `displayName`, `assetDescription`, and `metadata`. It fails when the asset already exists; set `failIfExists: false` to update it instead (metadata is merged key by key, and a warning lists the keys whose stored value changes).

`ee/assets.List` lists assets — filter by `namespace`, `types`, and `metadataQuery`. Set `fetchType` (default `STORE`). The output includes `assets`, `asset`, `uri`, and `size`.

`ee/assets.Delete` deletes an asset by `assetId` (required). It fails when the asset does not exist; set `failIfNotExists: false` to accept a missing asset with a warning.

`ee/assets.PurgeAssets` purges assets before an `endDate` (required) — control what is purged with `purgeAssets`, `purgeAssetUsages`, and `purgeAssetLineages` (all default `true`).

`ee/tests.RunTest` runs a single test suite — set `namespace` and `testId` (both required). Optionally set `testCases` and `failOnTestFailure` (default `false`).

`ee/tests.RunTests` runs all tests matching optional filters — set `namespace`, `flowId`, `includeChildNamespaces` (default `true`), and `failOnTestFailure` (default `false`).

`ee/assets.FreshnessTrigger` monitors asset freshness — set `maxStaleness` (required). Filter by `assetId`, `namespace`, `assetType`, and `metadataQuery`. The polling `interval` defaults to 1 hour.

`ee/cases.CreateCase` opens an incident-management Case, or attaches the current execution to an already-open matching one — set `title` (required unless `caseId` is set). Optionally set `severity`, `status` (default `OPEN`), `sla`, `assignees`, `watchers`, `assetIds`, `labels`, and `actions`. Set `linkMatchingExecutions: true` to attach to a case previously created by this same task instead of creating a new one.

`ee/reusableinputs.Set` creates reusable inputs or saves a new revision — set `reusableInputsId` (required). Set `inputs` to replace every input, or `defaults` to change only the defaults of existing inputs; the default of a `TABLE` input can be the URI of a CSV or ION file. Set `draft: true` to save a draft.

`ee/reusableinputs.List` lists the reusable inputs visible from a `namespace`, inherited ones included. Set `allowDraft` (default `true`) and `fetchType` (default `STORE`). The output includes `reusableInputs`, `uri`, and `size`.

`ee/reusableinputs.Delete` deletes reusable inputs by `reusableInputsId` (required) from the exact `namespace`.
