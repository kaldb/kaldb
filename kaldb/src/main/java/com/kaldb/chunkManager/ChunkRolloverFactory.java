package com.kaldb.chunkManager;

import com.kaldb.blobfs.BlobStore;
import com.kaldb.chunk.ReadWriteChunk;
import com.kaldb.chunkrollover.ChunkRollOverStrategy;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * A chunk rollover factory creates a rollover chunk task.
 *
 * <p>TODO: Consider using partial functions in future.
 */
public class ChunkRolloverFactory {
  private final ChunkRollOverStrategy chunkRollOverStrategy;
  private final BlobStore blobStore;
  private final MeterRegistry meterRegistry;

  public ChunkRolloverFactory(
      ChunkRollOverStrategy chunkRollOverStrategy, BlobStore blobStore, MeterRegistry registry) {
    this.chunkRollOverStrategy = chunkRollOverStrategy;
    this.blobStore = blobStore;
    this.meterRegistry = registry;
  }

  public RollOverChunkTask getRollOverChunkTask(ReadWriteChunk chunk) {
    return new RollOverChunkTask<>(chunk, meterRegistry, blobStore);
  }

  public ChunkRollOverStrategy getChunkRollOverStrategy() {
    return chunkRollOverStrategy;
  }
}
