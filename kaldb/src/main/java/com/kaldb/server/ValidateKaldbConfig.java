package com.kaldb.server;

import static com.google.common.base.Preconditions.checkArgument;
import static com.kaldb.logstore.search.SearchQuery.MAX_RESULT_WINDOW;

import com.kaldb.proto.config.KaldbConfigs;
import java.util.Arrays;
import java.util.List;

public class ValidateKaldbConfig {

  /**
   * ValidateConfig ensures that various config values across classes are consistent. The class
   * using a config is still expected to ensure the config values are valid. For example, the roles
   * can't be empty.
   */
  public static void validateConfig(KaldbConfigs.KaldbConfig KaldbConfig) {
    validateNodeRoles(KaldbConfig.getNodeRolesList());
    if (KaldbConfig.getNodeRolesList().contains(KaldbConfigs.NodeRole.INDEX)) {
      validateIndexConfig(KaldbConfig.getIndexerConfig());
    }
    if (KaldbConfig.getNodeRolesList().contains(KaldbConfigs.NodeRole.QUERY)) {
      validateQueryConfig(KaldbConfig.getQueryConfig());
    }
    if (KaldbConfig.getNodeRolesList().contains(KaldbConfigs.NodeRole.CACHE)) {
      validateCacheConfig(KaldbConfig.getCacheConfig());
    }
    if (KaldbConfig.getNodeRolesList().contains(KaldbConfigs.NodeRole.MANAGER)) {
      validateManagerConfig(KaldbConfig.getManagerConfig());
    }
  }

  private static void validateIndexConfig(KaldbConfigs.IndexerConfig indexerConfig) {
    checkArgument(
        indexerConfig.getServerConfig().getRequestTimeoutMs() >= 3000,
        "IndexerConfig requestTimeoutMs cannot less than 3000ms");
    checkArgument(
        indexerConfig.getDefaultQueryTimeoutMs() >= 1000,
        "IndexerConfig defaultQueryTimeoutMs cannot less than 1000ms");
    checkArgument(
        indexerConfig.getServerConfig().getRequestTimeoutMs()
            > indexerConfig.getDefaultQueryTimeoutMs(),
        "IndexerConfig requestTimeoutMs must be higher than defaultQueryTimeoutMs");
  }

  private static void validateQueryConfig(KaldbConfigs.QueryServiceConfig queryConfig) {
    checkArgument(
        queryConfig.getServerConfig().getRequestTimeoutMs() >= 3000,
        "QueryConfig requestTimeoutMs cannot less than 3000ms");
    checkArgument(
        queryConfig.getDefaultQueryTimeoutMs() >= 1000,
        "QueryConfig defaultQueryTimeoutMs cannot less than 1000ms");
    checkArgument(
        queryConfig.getServerConfig().getRequestTimeoutMs()
            > queryConfig.getDefaultQueryTimeoutMs(),
        "QueryConfig requestTimeoutMs must be higher than defaultQueryTimeoutMs");
    checkArgument(
        queryConfig.getZipkinDefaultMaxSpans() >= 1000,
        "QueryConfig zipkinDefaultMaxSpans cannot less than 1000");
    checkArgument(
        queryConfig.getZipkinDefaultMaxSpans() <= MAX_RESULT_WINDOW,
        "QueryConfig zipkinDefaultMaxSpans (%s) must not exceed the search result window (%s)",
        queryConfig.getZipkinDefaultMaxSpans(),
        MAX_RESULT_WINDOW);

    checkArgument(
        queryConfig.getZipkinDefaultLookbackMins() >= 1440,
        "QueryConfig zipkinDefaultLookbackMins cannot less than 1440");
  }

  private static void validateCacheConfig(KaldbConfigs.CacheConfig cacheConfig) {
    checkArgument(
        cacheConfig.getServerConfig().getRequestTimeoutMs() >= 3000,
        "CacheConfig requestTimeoutMs cannot less than 3000ms");
    checkArgument(
        cacheConfig.getDefaultQueryTimeoutMs() >= 1000,
        "CacheConfig defaultQueryTimeoutMs cannot less than 1000ms");
    checkArgument(
        cacheConfig.getServerConfig().getRequestTimeoutMs()
            > cacheConfig.getDefaultQueryTimeoutMs(),
        "CacheConfig requestTimeoutMs must be higher than defaultQueryTimeoutMs");
  }

  private static void validateManagerConfig(KaldbConfigs.ManagerConfig managerConfig) {
    checkArgument(
        managerConfig.getPartitionAssignmentConfig().getMinNumberOfPartitions() > 0,
        "ManagerConfig partitionAssignmentConfig.minNumberOfPartitions must be greater than 0");
  }

  public static void validateNodeRoles(List<KaldbConfigs.NodeRole> nodeRoleList) {
    // We don't need further checks for node roles since JSON parsing will throw away roles not part
    // of the enum
    checkArgument(
        !nodeRoleList.isEmpty(),
        "KalDB must start with at least 1 node role. Accepted roles are "
            + Arrays.toString(KaldbConfigs.NodeRole.values()));
  }
}
