package com.kaldb.metadata.recovery;

import com.kaldb.metadata.core.KaldbMetadataStore;
import com.kaldb.metadata.core.ZookeeperMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.zookeeper.CreateMode;

public class RecoveryNodeMetadataStore extends KaldbMetadataStore<RecoveryNodeMetadata> {
  public static final String RECOVERY_NODE_ZK_PATH = "/recoveryNode";

  /**
   * Initializes a recovery node metadata store at the RECOVERY_NODE_ZK_PATH. This should be used to
   * create/update the recovery nodes, and for listening to all recovery node events.
   */
  public RecoveryNodeMetadataStore(
      AsyncCuratorFramework curatorFramework,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry,
      boolean shouldCache) {
    super(
        new ZookeeperMetadataStore<>(
            curatorFramework,
            metadataStoreConfig.getZookeeperConfig(),
            CreateMode.EPHEMERAL,
            shouldCache,
            new RecoveryNodeMetadataSerializer().toModelSerializer(),
            RECOVERY_NODE_ZK_PATH,
            meterRegistry),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }

  /**
   * Initializes a recovery node metadata store at RECOVERY_NODE_ZK_PATH/{recoveryNodeName}. This
   * should be used to add listeners to specific recovery nodes, and is not expected to be used for
   * mutating any nodes.
   */
  public RecoveryNodeMetadataStore(
      AsyncCuratorFramework curatorFramework,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry,
      String recoveryNodeName,
      boolean shouldCache) {
    super(
        new ZookeeperMetadataStore<>(
            curatorFramework,
            metadataStoreConfig.getZookeeperConfig(),
            CreateMode.EPHEMERAL,
            shouldCache,
            new RecoveryNodeMetadataSerializer().toModelSerializer(),
            String.format("%s/%s", RECOVERY_NODE_ZK_PATH, recoveryNodeName),
            meterRegistry),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }
}
