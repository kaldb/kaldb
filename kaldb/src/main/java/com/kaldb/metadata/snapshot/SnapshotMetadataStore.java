package com.kaldb.metadata.snapshot;

import com.kaldb.metadata.core.KaldbPartitioningMetadataStore;
import com.kaldb.metadata.core.ZookeeperPartitioningMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.zookeeper.CreateMode;

public class SnapshotMetadataStore extends KaldbPartitioningMetadataStore<SnapshotMetadata> {
  public static final String SNAPSHOT_METADATA_STORE_ZK_PATH = "/partitioned_snapshot";

  // TODO: Consider restricting the update methods to only update live nodes only?

  public SnapshotMetadataStore(
      AsyncCuratorFramework curatorFramework,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry)
      throws Exception {
    super(
        new ZookeeperPartitioningMetadataStore<>(
            curatorFramework,
            metadataStoreConfig.getZookeeperConfig(),
            meterRegistry,
            CreateMode.PERSISTENT,
            new SnapshotMetadataSerializer().toModelSerializer(),
            SNAPSHOT_METADATA_STORE_ZK_PATH),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }
}
