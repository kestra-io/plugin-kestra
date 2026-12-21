# Kestra Kestra Plugin

## What

- Provides plugin components under `io.kestra.plugin.kestra`.
- Includes classes such as `List`, `NamespacesWithFlows`, `Fetch`, `List`.

## Why

- What user problem does this solve? Teams need to interact with Kestra itself to manage flows, executions, namespaces, and tests from orchestrated workflows instead of relying on manual console work, ad hoc scripts, or disconnected schedulers.
- Why would a team adopt this plugin in a workflow? It keeps Plugin steps in the same Kestra flow as upstream preparation, approvals, retries, notifications, and downstream systems.
- What operational/business outcome does it enable? It reduces manual handoffs and fragmented tooling while improving reliability, traceability, and delivery speed for processes that depend on Plugin.

## How

### Architecture

Single-module plugin. Source packages under `io.kestra.plugin`:

- `kestra`

### Key Plugin Classes

- `io.kestra.plugin.kestra.ee.assets.Delete`
- `io.kestra.plugin.kestra.ee.assets.FreshnessTrigger`
- `io.kestra.plugin.kestra.ee.assets.List`
- `io.kestra.plugin.kestra.ee.assets.PurgeAssets`
- `io.kestra.plugin.kestra.ee.assets.Set`
- `io.kestra.plugin.kestra.ee.cases.CreateCase`
- `io.kestra.plugin.kestra.ee.iam.bindings.Set`
- `io.kestra.plugin.kestra.ee.iam.groups.AddMember`
- `io.kestra.plugin.kestra.ee.iam.groups.Delete`
- `io.kestra.plugin.kestra.ee.iam.groups.List`
- `io.kestra.plugin.kestra.ee.iam.groups.RemoveMember`
- `io.kestra.plugin.kestra.ee.iam.groups.Set`
- `io.kestra.plugin.kestra.ee.iam.invitations.Create`
- `io.kestra.plugin.kestra.ee.iam.invitations.Delete`
- `io.kestra.plugin.kestra.ee.iam.invitations.List`
- `io.kestra.plugin.kestra.ee.iam.roles.Delete`
- `io.kestra.plugin.kestra.ee.iam.roles.List`
- `io.kestra.plugin.kestra.ee.iam.roles.Set`
- `io.kestra.plugin.kestra.ee.iam.serviceAccounts.Delete`
- `io.kestra.plugin.kestra.ee.iam.serviceAccounts.List`
- `io.kestra.plugin.kestra.ee.iam.serviceAccounts.Set`
- `io.kestra.plugin.kestra.ee.iam.tenantAccess.Delete`
- `io.kestra.plugin.kestra.ee.iam.tenantAccess.Set`
- `io.kestra.plugin.kestra.ee.reusableinputs.Delete`
- `io.kestra.plugin.kestra.ee.reusableinputs.List`
- `io.kestra.plugin.kestra.ee.reusableinputs.Set`
- `io.kestra.plugin.kestra.ee.tests.RunTest`
- `io.kestra.plugin.kestra.ee.tests.RunTests`
- `io.kestra.plugin.kestra.executions.Count`
- `io.kestra.plugin.kestra.executions.Delete`
- `io.kestra.plugin.kestra.executions.Kill`
- `io.kestra.plugin.kestra.executions.Query`
- `io.kestra.plugin.kestra.executions.Resume`
- `io.kestra.plugin.kestra.flows.Export`
- `io.kestra.plugin.kestra.flows.ExportById`
- `io.kestra.plugin.kestra.flows.List`
- `io.kestra.plugin.kestra.logs.Fetch`
- `io.kestra.plugin.kestra.namespaces.List`
- `io.kestra.plugin.kestra.namespaces.NamespacesWithFlows`
- `io.kestra.plugin.kestra.triggers.ScheduleMonitor`
- `io.kestra.plugin.kestra.triggers.Toggle`

### Project Structure

```
plugin-kestra/
├── src/main/java/io/kestra/plugin/kestra/triggers/
├── src/test/java/io/kestra/plugin/kestra/triggers/
├── build.gradle
└── README.md
```

### Targeting an unreleased Kestra

- `main` targets the released Kestra, or the upcoming Kestra's RC during an RC window, and is the only branch releases are cut from.
- Work needing an unreleased Kestra goes to `next/v<X.Y>` (e.g. `next/v2.1`), which sets `kestraVersion=<X.Y>.0-SNAPSHOT`; tests there run on the `develop` images and `kestraImageVersion` is ignored. Merge `main` into it regularly.
- Each push to `next/v<X.Y>` publishes `io.kestra.plugin:plugin-kestra:<X.Y>.0-next-SNAPSHOT` (the `kestraVersion` core version with `-next` before `-SNAPSHOT`) to `https://central.sonatype.com/repository/maven-snapshots/`, for develop and RC instances: `kestra plugins install io.kestra.plugin:plugin-kestra:<X.Y>.0-next-SNAPSHOT --repositories=https://central.sonatype.com/repository/maven-snapshots/`. EE resolves the highest installed version by default, so pin `version: <X.Y>.0-next-SNAPSHOT` on the tasks when a released `plugin-kestra` is also installed.
- Release against the Kestra RC, before the final image. The Kestra X.Y.0 Docker image ships the newest plugin-kestra already released whose minimum core version (its `kestraVersion`, indexed at release) is at or below X.Y.0. A plugin-kestra released after that image misses it. That is how the 2.1.0 image shipped plugin-kestra 2.5.0, without `CaseEvent` or `SetTicket`.
- When Kestra publishes `X.Y.0-rcN`:
  1. Check that `io.kestra:core:X.Y.0-rcN`, `kestra/kestra:vX.Y.0-rcN-slim` and `kestra-ee:vX.Y.0-rcN-no-plugins` exist.
  2. Wait until `io.kestra:kestra-api-client:X.Y.0-rcN` is on Maven Central. client-sdk tags it as `vX.Y.0-rcN-java` on its `next/v<X.Y>`.
  3. On `next/v<X.Y>`, set `kestraVersion` and `kestraImageVersion` to `X.Y.0-rcN` and `kestra-api-client` to `X.Y.0-rcN`. Let CI go green, EE included.
  4. Merge `next/v<X.Y>` into `main`, delete the branch, and release from `main`.
  5. Check that the release is listed: `curl -s https://api.kestra.io/v1/plugins/artifacts/core-compatibility/X.Y.0 | jq '.[] | select(.artifactId=="plugin-kestra") | .versions[0]'`.
  6. If a later RC changes the API, bump the three versions on `main` and release a patch.

  Do all of this before the kestra-ee `Publish docker` workflow runs for `vX.Y.0`.
- Once Kestra X.Y.0 is released: wait until `kestra-api-client:X.Y.0` is on Maven Central. Then set `kestraVersion`, `kestraImageVersion` and `kestra-api-client` to `X.Y.0` on `main`, so CI runs against the final image, and release a patch.
- From the RC release on, `main` no longer serves Kestra X.(Y-1). Hotfixes for that line go to a `releases/vX.(Y-1).x` branch cut from the last commit before the merge.

## References

- https://kestra.io/docs/plugin-developer-guide
- https://kestra.io/docs/plugin-developer-guide/contribution-guidelines
