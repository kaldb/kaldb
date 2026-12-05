package com.slack.astra.clusterManager;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.slack.astra.metadata.core.AstraMetadataStoreChangeListener;
import com.slack.astra.metadata.replica.ReplicaMetadata;
import com.slack.astra.metadata.replica.ReplicaMetadataStore;
import com.slack.astra.metadata.snapshot.SnapshotMetadata;
import com.slack.astra.metadata.snapshot.SnapshotMetadataStore;
import com.slack.astra.proto.config.AstraConfigs;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Field;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Controlled reproductions against the checkout's real ReplicaCreationService implementation. */
public final class ReplicaCreationRaceRepro {
  private static final List<String> SCENARIOS =
      List.of("duplicates", "shutdown-cancellation", "debounce", "late-callback");

  /** Runs one scenario or all scenarios; the default contract expects the bugs to be fixed. */
  public static void main(String[] args) {
    try {
      run(args);
    } catch (Exception error) {
      System.err.println("PROBE ERROR: " + error);
      error.printStackTrace();
      System.exit(2);
    }
  }

  private static void run(String[] args) throws Exception {
    String scenario = args.length == 0 ? "all" : args[0];
    boolean expectBugs = args.length > 1 && args[1].equals("--expect-bugs");
    if (!scenario.equals("all") && !SCENARIOS.contains(scenario)) {
      throw new IllegalArgumentException("Unknown scenario: " + scenario);
    }
    int failures = 0;
    for (String name : scenario.equals("all") ? SCENARIOS : List.of(scenario)) {
      Result result =
          switch (name) {
            case "duplicates" -> duplicates();
            case "shutdown-cancellation" -> shutdownCancellation();
            case "debounce" -> debounce();
            case "late-callback" -> lateCallback();
            default -> throw new IllegalArgumentException(name);
          };
      boolean passed = expectBugs ? !result.fixed() : result.fixed();
      System.out.printf(
          "%s %s [%s]: %s%n",
          passed ? "PASS" : "FAIL", name, result.fixed() ? "FIXED" : "BUG", result.details());
      if (!passed) {
        failures++;
      }
    }
    if (failures > 0) {
      System.exit(1);
    }
  }

  private static Result duplicates() throws Exception {
    try (Fixture fixture = new Fixture("rep1")) {
      Map<String, ReplicaMetadata> persisted = new LinkedHashMap<>();
      AtomicBoolean cacheVisible = new AtomicBoolean();
      when(fixture.replicas.listSync())
          .thenAnswer(ignored -> cacheVisible.get() ? List.copyOf(persisted.values()) : List.of());
      // Model persistence independently of its delayed watch cache. Only record IDs are unique.
      when(fixture.replicas.createAsync(any()))
          .thenAnswer(
              invocation -> {
                ReplicaMetadata replica = invocation.getArgument(0);
                if (persisted.putIfAbsent(replica.name, replica) != null) {
                  return CompletableFuture.failedFuture(
                      new IllegalStateException("Replica ID already exists"));
                }
                return CompletableFuture.completedFuture(replica.name);
              });
      fixture.service.createReplicasForUnassignedSnapshots();
      fixture.service.createReplicasForUnassignedSnapshots();
      int beforeCacheCatchup = persisted.size();
      cacheVisible.set(true);
      fixture.service.createReplicasForUnassignedSnapshots();
      return new Result(
          beforeCacheCatchup == 1 && persisted.size() == 1,
          "records for one snapshot/set before cache catch-up="
              + beforeCacheCatchup
              + ", after another pass with visible cache="
              + persisted.size()
              + "; expected 1 throughout");
    }
  }

  private static Result shutdownCancellation() throws Exception {
    try (Fixture fixture = new Fixture("rep1", "rep2")) {
      List<String> writes = Collections.synchronizedList(new ArrayList<>());
      CountDownLatch firstWrite = new CountDownLatch(1);
      CountDownLatch finished = new CountDownLatch(1);
      AtomicBoolean interruptPreserved = new AtomicBoolean();
      AtomicReference<Exception> workerError = new AtomicReference<>();
      when(fixture.replicas.createAsync(any()))
          .thenAnswer(
              invocation -> {
                ReplicaMetadata replica = invocation.getArgument(0);
                writes.add(replica.replicaSet);
                if (replica.replicaSet.equals("rep1")) {
                  firstWrite.countDown();
                  return new CompletableFuture<String>();
                }
                return CompletableFuture.completedFuture(replica.name);
              });
      fixture.service.startAsync().awaitRunning(5, TimeUnit.SECONDS);
      // Use the service's actual worker so stopAsync()/shutdownNow() delivers the interruption.
      fixture.executor.submit(
          () -> {
            try {
              fixture.service.createReplicasForUnassignedSnapshots();
            } catch (Exception error) {
              workerError.set(error);
            } finally {
              interruptPreserved.set(Thread.currentThread().isInterrupted());
              finished.countDown();
            }
          });
      if (!firstWrite.await(5, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Worker did not submit the first write");
      }
      fixture.service.stopAsync().awaitTerminated(5, TimeUnit.SECONDS);
      if (!finished.await(5, TimeUnit.SECONDS)) {
        return new Result(false, "worker did not stop within 5 seconds of shutdown");
      }
      if (workerError.get() != null) {
        throw new IllegalStateException("Unexpected worker failure", workerError.get());
      }
      return new Result(
          writes.equals(List.of("rep1")) && interruptPreserved.get(),
          "submitted replica sets="
              + writes
              + ", interrupt preserved="
              + interruptPreserved.get()
              + "; expected [rep1] and true");
    }
  }

  private static Result debounce() throws Exception {
    try (Fixture fixture = new Fixture("rep1")) {
      fixture.service.startAsync().awaitRunning(5, TimeUnit.SECONDS);
      ScheduledFuture<?> pending = mock(ScheduledFuture.class);
      when(pending.getDelay(TimeUnit.SECONDS)).thenReturn(0L);
      when(pending.getDelay(TimeUnit.MILLISECONDS)).thenReturn(500L);
      when(pending.getDelay(TimeUnit.MICROSECONDS)).thenReturn(500_000L);
      when(pending.getDelay(TimeUnit.NANOSECONDS)).thenReturn(500_000_000L);
      Field pendingTask = ReplicaCreationService.class.getDeclaredField("pendingTask");
      pendingTask.setAccessible(true);
      pendingTask.set(fixture.service, pending);
      fixture.service.runOneIteration();
      boolean retained = pendingTask.get(fixture.service) == pending;
      return new Result(
          retained,
          "pending task with 500ms remaining was "
              + (retained ? "retained" : "replaced by an additional queued pass")
              + "; expected retained");
    }
  }

  private static Result lateCallback() throws Exception {
    try (Fixture fixture = new Fixture("rep1")) {
      AtomicReference<AstraMetadataStoreChangeListener<SnapshotMetadata>> dispatched =
          new AtomicReference<>();
      doAnswer(
              invocation -> {
                dispatched.set(invocation.getArgument(0));
                return null;
              })
          .when(fixture.snapshots)
          .addListener(any());
      fixture.service.startAsync().awaitRunning(5, TimeUnit.SECONDS);
      if (dispatched.get() == null) {
        throw new IllegalStateException("Service did not register its snapshot listener");
      }
      fixture.service.stopAsync().awaitTerminated(5, TimeUnit.SECONDS);
      try {
        // Model a callback already dispatched before listener removal, delivered after shutdown.
        dispatched.get().onMetadataStoreChanged(fixture.snapshot);
        return new Result(
            true, "late snapshot callback returned without scheduling on stopped executor");
      } catch (java.util.concurrent.RejectedExecutionException expected) {
        return new Result(false, "late snapshot callback threw RejectedExecutionException");
      }
    }
  }

  private record Result(boolean fixed, String details) {}

  private static final class Fixture implements AutoCloseable {
    private final ReplicaMetadataStore replicas = mock(ReplicaMetadataStore.class);
    private final SnapshotMetadataStore snapshots = mock(SnapshotMetadataStore.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final SnapshotMetadata snapshot;
    private final ReplicaCreationService service;
    private final ScheduledExecutorService executor;

    Fixture(String... sets) throws Exception {
      long now = Instant.now().toEpochMilli();
      snapshot = new SnapshotMetadata("repro", now - 1, now, 0, "repro", 100);
      var config =
          AstraConfigs.ManagerConfig.newBuilder()
              .setEventAggregationSecs(60)
              .setScheduleInitialDelayMins(60)
              .setReplicaCreationServiceConfig(
                  AstraConfigs.ManagerConfig.ReplicaCreationServiceConfig.newBuilder()
                      .setSchedulePeriodMins(10)
                      .setReplicaLifespanMins(1440)
                      .addAllReplicaSets(List.of(sets)))
              .build();
      service = new ReplicaCreationService(replicas, snapshots, config, registry);
      Field worker = ReplicaCreationService.class.getDeclaredField("executorService");
      worker.setAccessible(true);
      executor = (ScheduledExecutorService) worker.get(service);
      when(replicas.listSync()).thenReturn(List.of());
      when(snapshots.listSync()).thenReturn(List.of(snapshot));
    }

    /** Stops probe-owned workers and releases the meter registry. */
    @Override
    public void close() throws Exception {
      if (service.isRunning()) {
        service.stopAsync().awaitTerminated(5, TimeUnit.SECONDS);
      }
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      registry.close();
    }
  }
}
