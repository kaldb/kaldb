package com.kaldb.metadata.redaction;

import static org.assertj.core.api.Assertions.assertThat;

import com.kaldb.metadata.core.CuratorBuilder;
import com.kaldb.metadata.core.KaldbMetadataTestUtils;
import com.kaldb.metadata.fieldredaction.FieldRedactionMetadata;
import com.kaldb.metadata.fieldredaction.FieldRedactionMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.time.Instant;
import org.apache.curator.test.TestingServer;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class FieldRedactionMetadataStoreTest {

  private SimpleMeterRegistry meterRegistry;
  private TestingServer testingServer;
  private AsyncCuratorFramework curatorFramework;
  private FieldRedactionMetadataStore store;

  @BeforeEach
  public void setUp() throws Exception {
    meterRegistry = new SimpleMeterRegistry();
    testingServer = new TestingServer();

    KaldbConfigs.MetadataStoreConfig metadataStoreConfig =
        KaldbConfigs.MetadataStoreConfig.newBuilder()
            .setMode(KaldbConfigs.MetadataStoreMode.ZOOKEEPER_EXCLUSIVE)
            .setZookeeperConfig(
                KaldbConfigs.ZookeeperConfig.newBuilder()
                    .setZkConnectString(testingServer.getConnectString())
                    .setZkPathPrefix("Test")
                    .setZkSessionTimeoutMs(1000)
                    .setZkConnectionTimeoutMs(1000)
                    .setSleepBetweenRetriesMs(500)
                    .setZkCacheInitTimeoutMs(1000)
                    .build())
            .build();
    this.curatorFramework =
        CuratorBuilder.build(meterRegistry, metadataStoreConfig.getZookeeperConfig());
    store =
        new FieldRedactionMetadataStore(curatorFramework, metadataStoreConfig, meterRegistry, true);
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (store != null) store.close();
    curatorFramework.unwrap().close();
    testingServer.close();
    meterRegistry.close();
  }

  @Test
  public void testFieldRedactionMetadataStore() throws IOException {
    final String name = "testRedaction";
    final String fieldName = "testField";
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();

    FieldRedactionMetadata fieldRedactionMetadata =
        new FieldRedactionMetadata(name, fieldName, start, end);

    assertThat(fieldRedactionMetadata.name).isEqualTo(name);
    assertThat(fieldRedactionMetadata.fieldName).isEqualTo(fieldName);
    assertThat(fieldRedactionMetadata.startTimeEpochMs).isEqualTo(start);
    assertThat(fieldRedactionMetadata.endTimeEpochMs).isEqualTo(end);

    store.createSync(fieldRedactionMetadata);
    assertThat(KaldbMetadataTestUtils.listSyncUncached(store).size()).isEqualTo(1);
  }
}
