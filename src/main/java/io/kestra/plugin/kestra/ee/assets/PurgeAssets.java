package io.kestra.plugin.kestra.ee.assets;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.commons.lang3.NotImplementedException;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Output;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kestra.AbstractKestraTask;
import io.kestra.sdk.model.QueryFilter;
import io.kestra.sdk.model.QueryFilterField;
import io.kestra.sdk.model.QueryFilterOp;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.utils.Rethrow.throwBiConsumer;

@SuperBuilder(toBuilder = true)
@Getter
@NoArgsConstructor
@Schema(
    title = "Purges assets from the catalog based on retention policies",
    description = "By default, the task purges assets and asset usage events (execution view) matching the filters. You can configure it to only purge specific types of records. Asset lineage is deleted along with the purged assets directly. Asset usage event purging currently does not support filtering by asset type or metadata."
)
@Plugin(
    examples = {
        @Example(
            title = "Purge old staging tables",
            full = true,
            code = """
                id: purge_staging_assets
                namespace: company.data

                tasks:
                  - id: cleanup_staging
                    type: io.kestra.plugin.kestra.ee.assets.PurgeAssets
                    namespace: company.data
                    assetType:
                      - io.kestra.plugin.ee.assets.Table
                    metadata:
                      model_layer: staging
                    endDate: "{{ now() | dateAdd(-90, 'DAYS') }}"
                """
        ),
        @Example(
            title = "Scheduled retention policy",
            full = true,
            code = """
                id: asset_retention_policy
                namespace: company.infra

                triggers:
                  - id: monthly_cleanup
                    type: io.kestra.plugin.core.trigger.Schedule
                    cron: "0 0 1 * *"

                tasks:
                  - id: purge_old_vms
                    type: io.kestra.plugin.kestra.ee.assets.PurgeAssets
                    assetType:
                      - io.kestra.plugin.ee.assets.VM
                    endDate: "{{ now() | dateAdd(-180, 'DAYS') }}"
                """
        )
    }
)
public class PurgeAssets extends AbstractKestraTask implements RunnableTask<PurgeAssets.PurgeOutput> {
    @Nullable
    @Schema(
        title = "Filter assets by namespace",
        description = "Exact match or prefix with .*"
    )
    @PluginProperty(group = "connection")
    private Property<String> namespace;

    @Nullable
    @Schema(
        title = "Filter assets by id"
    )
    @PluginProperty(group = "advanced")
    private Property<String> assetId;

    @Nullable
    @Schema(
        title = "Filter by asset types"
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> assetType;

    @Nullable
    @Schema(
        title = "Metadata filters"
    )
    private Property<java.util.List<FieldQuery>> metadataQuery;

    @NotNull
    @Schema(
        title = "Purge assets created or updated before this date (ISO 8601)"
    )
    @PluginProperty(group = "main")
    private Property<Instant> endDate;

    @NotNull
    @Schema(
        title = "Whether to purge assets matching the filters"
    )
    @Builder.Default
    @PluginProperty(group = "main")
    private Property<Boolean> purgeAssets = Property.ofValue(true);

    @NotNull
    @Schema(
        title = "Whether to purge asset usage events (execution view) matching the filters"
    )
    @Builder.Default
    @PluginProperty(group = "main")
    private Property<Boolean> purgeAssetUsages = Property.ofValue(true);

    /**
     * @deprecated since Kestra 2.1, lineage is stored as asset relations and deleted along with the purged assets.
     */
    @Deprecated
    @Schema(
        title = "Deprecated: has no effect",
        description = "Since Kestra 2.1, asset lineage is stored as asset relations and is deleted along with the purged assets. Kept so existing flows remain valid."
    )
    @Nullable
    @PluginProperty(group = "advanced")
    private Property<Boolean> purgeAssetLineages;

    @Override
    public PurgeOutput run(RunContext runContext) throws Exception {
        Boolean rPurgeAssetUsages = runContext.render(purgeAssetUsages).as(Boolean.class).orElse(true);

        String rAssetId = runContext.render(assetId).as(String.class).orElse(null);
        List<String> rAssetType = runContext.render(assetType).asList(String.class);
        List<FieldQuery> rMetadataQuery = runContext.render(metadataQuery).asList(FieldQuery.class);

        // TODO Remove once asset usage events support filtering by type and metadata (https://github.com/kestra-io/kestra-ee/issues/6851)
        if (rPurgeAssetUsages) {
            if (!rAssetType.isEmpty()) {
                throw new NotImplementedException("Asset type filtering is not yet implemented for usage events");
            }

            if (!rMetadataQuery.isEmpty()) {
                throw new NotImplementedException("Asset metadata filtering is not yet implemented for usage events");
            }
        }

        var kestraClient = kestraClient(runContext);
        PurgeOutput.PurgeOutputBuilder outputBuilder = PurgeOutput.builder();

        String rNamespace = runContext.render(namespace).as(String.class).orElse(null);
        Instant rEndDate = runContext.render(endDate).as(Instant.class).orElse(null);
        var rTenantForPurge = runContext.render(tenantId).as(String.class).orElse(runContext.flowInfo().tenantId());
        if (runContext.render(purgeAssets).as(Boolean.class).orElse(true)) {
            outputBuilder.purgedAssetsCount(
                kestraClient.assets().deleteAssetsByQuery(
                    rTenantForPurge,
                    this.toQueryFilters(
                        rAssetId,
                        rNamespace,
                        rAssetType,
                        rMetadataQuery,
                        rEndDate,
                        QueryFilterField.ID,
                        QueryFilterField.UPDATED
                    ),
                    true
                ).getCount()
            );
        }

        if (rPurgeAssetUsages) {
            outputBuilder.purgedAssetUsagesCount(
                kestraClient.assets().deleteAssetUsagesByQuery(
                    rTenantForPurge,
                    this.toQueryFilters(
                        rAssetId,
                        rNamespace,
                        rAssetType,
                        rMetadataQuery,
                        rEndDate,
                        QueryFilterField.ASSET_ID,
                        QueryFilterField.CREATED
                    )
                ).getCount()
            );
        }

        // Kept for backward compatibility: lineage events no longer exist, lineage relations go with the purged assets.
        if (purgeAssetLineages != null) {
            runContext.logger().warn("'purgeAssetLineages' is deprecated and has no effect: asset lineage is deleted along with the purged assets.");
        }
        if (runContext.render(purgeAssetLineages).as(Boolean.class).orElse(true)) {
            outputBuilder.purgedAssetLineagesCount(0);
        }

        return outputBuilder.build();
    }

    private java.util.List<QueryFilter> toQueryFilters(
        String assetId,
        String namespace,
        java.util.List<String> typesFilter,
        java.util.List<FieldQuery> metadataQuery,
        Instant endDate,
        QueryFilterField idField,
        QueryFilterField dateField) {
        java.util.List<QueryFilter> queryFilters = new ArrayList<>();

        if (assetId != null) {
            queryFilters.add(
                new QueryFilter()
                    .field(idField)
                    .operation(QueryFilterOp.EQUALS)
                    .value(assetId)
            );
        }

        if (namespace != null) {
            queryFilters.add(
                new QueryFilter()
                    .field(QueryFilterField.NAMESPACE)
                    .operation(QueryFilterOp.PREFIX)
                    .value(namespace)
            );
        }

        if (!typesFilter.isEmpty()) {
            queryFilters.add(
                new QueryFilter()
                    .field(QueryFilterField.TYPE)
                    .operation(QueryFilterOp.IN)
                    .value(typesFilter)
            );
        }

        if (!metadataQuery.isEmpty()) {
            Map<QueryType, java.util.List<FieldQuery>> byOpType = metadataQuery.stream().collect(Collectors.groupingBy(FieldQuery::type));
            byOpType.forEach(throwBiConsumer((key, value) ->
            {
                Map<String, String> metadataMap = value.stream().collect(
                    Collectors.toMap(
                        FieldQuery::field,
                        FieldQuery::value
                    )
                );

                queryFilters.add(
                    new QueryFilter()
                        .field(QueryFilterField.METADATA)
                        .operation(key.toQueryFilterOp())
                        .value(metadataMap)
                );
            }));
        }

        if (endDate != null) {
            queryFilters.add(
                new QueryFilter()
                    .field(dateField)
                    .operation(QueryFilterOp.LESS_THAN_OR_EQUAL_TO)
                    .value(endDate)
            );
        }

        return queryFilters;
    }

    @Getter
    @Builder
    public static class PurgeOutput implements Output {
        @Schema(
            title = "Number of assets purged"
        )
        @PluginProperty(group = "advanced")
        private Integer purgedAssetsCount;

        @Schema(
            title = "Number of asset usages purged"
        )
        @PluginProperty(group = "advanced")
        private Integer purgedAssetUsagesCount;

        /**
         * @deprecated since Kestra 2.1, lineage is deleted along with the purged assets and is not counted.
         */
        @Deprecated
        @Schema(
            title = "Deprecated: always 0",
            description = "Since Kestra 2.1, asset lineage is deleted along with the purged assets and is not counted separately. Kept so existing expressions remain valid."
        )
        @PluginProperty(group = "advanced")
        private Integer purgedAssetLineagesCount;
    }
}
