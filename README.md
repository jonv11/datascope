# datascope

A production-quality Scala library for scoped, dependency-aware lifecycle management of Spark Dataset / DataFrame persistence.

---

## The Problem

Engineers building complex Spark pipelines routinely create expensive intermediate datasets that are reused across multiple branches. Managing their lifecycle by hand is error-prone:

- `persist()` is forgotten, causing repeated expensive recomputation
- `unpersist()` is forgotten, causing memory pressure and GC pressure on executors
- `unpersist()` is called too early, triggering recomputation of data that was still needed
- Long lineage chains grow without checkpointing, causing driver OOMs on large pipelines
- Branching pipelines make it difficult to reason about when an intermediate is no longer needed

datascope solves this with a **scoped lifecycle manager** that tracks managed datasets, their explicit dependency relationships, their stabilization state, and their safe release opportunities — while adding minimal friction to ordinary Spark code.

---

## What datascope does

- Creates a named **scope** that owns a set of managed datasets
- Applies persistence policies (cache, persist, checkpoint) when datasets are registered
- Tracks explicit **dependency relationships** between managed datasets
- Tracks **lifecycle state**: registered → persistence applied → materialized → released
- Supports **conservative auto-release**: a parent dataset is automatically unpersisted once all of its managed descendants have been explicitly declared as materialized
- Guarantees **deterministic cleanup** on scope close: all owned datasets are unpersisted in a `finally` block
- Produces a structured **scope summary** on close for operational visibility
- Provides rich **diagnostics** throughout scope execution

## What datascope does NOT do

- **It does not replace the Spark Dataset/DataFrame API.** The caller continues to write normal Spark transformations and actions using `managed.ds`.
- **It does not create a transformation DSL.** It provides a small set of lifecycle-oriented helpers; Spark remains the primary API surface.
- **It does not trigger hidden Spark actions.** Lifecycle calls (`manage`, `persist`, `cache`, `release`, `markMaterialized`) never call `count`, `collect`, `write`, `checkpoint()`, or any equivalent. Materialization is always explicit.
- **It does not observe arbitrary Scala variable reachability.** datascope only manages datasets that are explicitly registered through a scope. It does not claim to inspect unmanaged DataFrame lineage or JVM object graphs.
- **It does not pretend to be a garbage collector.** Release decisions are based entirely on explicit managed state — dependency edges you registered and materialization declarations you made.

---

## Quick start

### Simple persisted intermediate

```scala
import com.jonv11.datascope.PersistenceScope

PersistenceScope.use("my-pipeline") { scope =>
  val joined = scope.persist(input.join(dim, "id"), name = "joined")

  val result = joined.ds.groupBy("region").count()
  result.write.mode("overwrite").parquet(outputPath)

  scope.markMaterialized(joined, reason = "parquet write")
  // joined is auto-released here (no live descendants)

  result
}
// Any remaining owned datasets are released on scope close
```

### Branching pipeline with auto-release

```scala
PersistenceScope.use("branching-pipeline") { scope =>
  val base = scope.persist(expensiveJoin, name = "base")

  // Register dependency edges so the scope knows base is needed by both branches
  val branchA = scope.derive(base, name = "branch-a")(_.filter($"region" === "US"))
  val branchB = scope.derive(base, name = "branch-b")(_.filter($"region" === "EU"))

  branchA.ds.write.mode("overwrite").parquet(pathA)
  scope.markMaterialized(branchA, reason = "parquet write")

  branchB.ds.write.mode("overwrite").parquet(pathB)
  scope.markMaterialized(branchB, reason = "parquet write")
  // base is auto-released here: all descendants are now materialized
}
```

### Borrowed dataset (owned by outer scope)

```scala
// existingDf is owned by an outer scope or external code
PersistenceScope.use("inner-pipeline") { scope =>
  val borrowed = scope.manage(existingDf, name = "shared-input", ownership = Borrowed)
  val derived  = scope.derive(borrowed, name = "filtered")(_.filter($"active"))
  // ... use derived.ds ...
  // borrowed is never released by this scope
}
```

### Checkpoint usage

```scala
import com.jonv11.datascope.config.ScopeConfig

PersistenceScope.use("checkpoint-pipeline", ScopeConfig(checkpointDir = Some("/tmp/checkpoints"))) { scope =>
  val longLineage = scope.checkpoint(veryLongPipelineDf, name = "cut-point")

  // The scope sets the checkpoint directory; YOU trigger the action:
  val checkpointed = longLineage.ds.checkpoint()
  scope.markMaterialized(longLineage, reason = "checkpoint triggered")

  // Use checkpointed for further transformations
  checkpointed.groupBy("key").count().write.parquet(outputPath)
}
```

See [docs/examples/](docs/examples/) for complete end-to-end examples.

---

## Core concepts

### PersistenceScope

The primary entry point. Use `PersistenceScope.use("name") { scope => ... }` to create a scope. The `use` method guarantees scope cleanup via `try/finally`.

**Precondition:** an active `SparkSession` must exist (`SparkSession.active`).

### ManagedDataset[T]

A thin, typed wrapper around a Spark `Dataset[T]`. Access the underlying dataset via `managed.ds`. The wrapper carries:

- A unique `ResourceId`
- A human-readable `name`
- The applied `PersistencePolicy`
- The `Ownership` kind
- The set of parent `ResourceId`s (direct managed parents)

The wrapper is immutable. Mutable lifecycle state lives in the scope's internal registry.

### PersistencePolicy

| Policy | Description |
|--------|-------------|
| `NoPersistence` | No persistence applied; dataset is tracked for dependency purposes only |
| `Cache` | Equivalent to `Dataset.cache()` (MEMORY_AND_DISK) |
| `Persist(level)` | `Dataset.persist(level)` at a specific `StorageLevel` |
| `CheckpointReliable` | Scope sets checkpoint dir; caller must invoke `managed.ds.checkpoint()` |
| `CheckpointLocal` | Scope tracks; caller must invoke `managed.ds.localCheckpoint()` |
| `PersistThenCheckpoint(level)` | Persists immediately; caller handles checkpoint |

**Important:** `CheckpointReliable` and `CheckpointLocal` require `ScopeConfig.checkpointDir` to be set. The scope intentionally does not call `.checkpoint()` — it is a Spark action and must remain explicit.

### Ownership

| Ownership | Scope behaviour |
|-----------|-----------------|
| `Owned` (default) | Scope may auto-release; must release on close |
| `Borrowed` | Scope tracks but never releases |
| `Shared` | Tracked; released on scope close but not auto-released unless planner confirms safety |

### Lifecycle states

```
Registered
    │   (policy applied)
    ▼
PersistenceApplied
    │   (caller declares materialization)
    ▼
Materialized(reason, timestamp)
    │   (explicit/auto/close release)
    ▼
Released(trigger, timestamp)
```

### Dependency tracking

Dependencies are registered explicitly using scope helpers:

```scala
val child = scope.derive(parent, name = "child")(_.filter(...))
```

The scope records the `parent → child` edge. The release planner uses this graph to determine when a parent's descendants are all stabilized.

Multi-parent dependencies:

```scala
val joined = scope.derive(Seq(left, right), name = "joined") {
  left.ds.join(right.ds, "id")
}
```

**Important:** `derive` is a convenience helper, not a requirement. You can still write:

```scala
val child = scope.manage(parent.ds.filter(...), name = "child")
```

But without a `derive` call, the scope will not know about the dependency and cannot auto-release the parent based on child stabilization.

### Stabilization / materialization declaration

Spark persistence is lazy: calling `.persist()` or `.cache()` only marks the dataset plan. The data is not in memory until a Spark action triggers computation. datascope tracks this distinction:

- `PersistenceApplied` — `.persist()` was called, but no action has been run yet
- `Materialized` — the caller has explicitly declared that an action was run

```scala
managed.ds.write.mode("overwrite").parquet(path)
scope.markMaterialized(managed, reason = "parquet write")
```

`markMaterialized` does **not** trigger any Spark action. It is a pure metadata update.

### Conservative auto-release

When `markMaterialized(child)` is called with `autoReleaseEnabled = true` (the default), the scope checks whether each direct parent of `child` is now eligible for release:

1. All managed descendants of the parent must be `Materialized` or `Released`
2. The parent must be `Owned`
3. The release planner must produce an `Allow` decision

If these conditions hold, the parent is unpersisted immediately and its state is updated to `Released(AutoRelease, ...)`. The process recurses up the ancestor chain.

If any condition fails, the parent is retained with a logged reason.

**Conservative guarantee:** if there is any ambiguity, the dataset is retained. The system never releases early.

---

## API reference

### `PersistenceScope.use`

```scala
PersistenceScope.use[A](name: String, config: ScopeConfig = ScopeConfig())(f: PersistenceScope => A): A
```

### Registration methods

| Method | Description |
|--------|-------------|
| `manage(df, name, policy, ownership)` | Register with full control |
| `cache(df, name)` | Register with Cache policy |
| `persist(df, name, level)` | Register with Persist(level) policy |
| `checkpoint(df, name)` | Register with CheckpointReliable policy |
| `localCheckpoint(df, name)` | Register with CheckpointLocal policy |

### Derive methods

| Method | Description |
|--------|-------------|
| `derive(parent, name, policy)(transform)` | Single-parent derive with dependency tracking |
| `derive(parents, name, policy)(transform)` | Multi-parent derive |

### Lifecycle methods

| Method | Description |
|--------|-------------|
| `markMaterialized(managed, reason)` | Declare that an action was run; triggers auto-release check |
| `release(managed)` | Explicitly unpersist; idempotent |

### Diagnostics methods

| Method | Description |
|--------|-------------|
| `diagnostics` | Per-dataset diagnostic snapshots with planner decisions |
| `summary` | Structured lifecycle event counts |

---

## ScopeConfig

```scala
case class ScopeConfig(
  autoReleaseEnabled: Boolean = true,   // enable conservative auto-release
  blockingUnpersist: Boolean = false,   // use unpersist(blocking=true)
  checkpointDir: Option[String] = None  // required for CheckpointReliable
)
```

---

## Safety guarantees and limitations

1. **Scope close is guaranteed.** The `use` method wraps the body in `try/finally`. Even if the body throws, `close()` is called.
2. **Borrowed resources are never released.** The scope never calls `unpersist` on a `Borrowed` dataset, regardless of the call path.
3. **Release is idempotent.** Calling `release` on an already-released dataset is a no-op.
4. **Auto-release is conservative.** A parent is only released when the planner can confirm that all managed descendants are stabilized. Unregistered datasets in the Spark logical plan are not considered.
5. **datascope only manages what it registers.** If you create a `Dataset` outside of scope helpers and do not register it, datascope does not track it and will not release it.
6. **Checkpoint cleanup is not handled.** Checkpointed data written to HDFS or local storage is not deleted by datascope. Clean up checkpoint directories externally.
7. **Thread safety.** The registry and graph use concurrent data structures. The scope is safe for incidental concurrent access but is not designed as a shared concurrent resource across multiple driver threads.

---

## Building

Requires JDK 17 and Gradle wrapper.

```bash
# Compile
./gradlew compileScala

# Run all tests
./gradlew test

# Run a specific spec
./gradlew test --tests "com.jonv11.datascope.PersistenceScopeSpec"
```

Spark is declared as `compileOnly` in the main source set. Tests use `testImplementation` (Spark is on the test runtime classpath). Library consumers must provide their own Spark runtime.

---

## Architecture notes

See `src/main/scala/com/jonv11/datascope/` for the full source. Key components:

| File | Role |
|------|------|
| `core/ResourceId.scala` | Typed UUID-based identifier (AnyVal) |
| `core/PersistencePolicy.scala` | Sealed trait hierarchy for persistence intent |
| `core/Ownership.scala` | Owned / Borrowed / Shared semantics |
| `core/LifecycleState.scala` | State machine: Registered → PersistenceApplied → Materialized → Released |
| `core/ManagedDataset.scala` | Thin typed wrapper (immutable) |
| `config/ScopeConfig.scala` | Scope configuration (all defaults safe) |
| `registry/ScopeRegistry.scala` | Thread-safe ConcurrentHashMap + AtomicReference state |
| `graph/DependencyGraph.scala` | Bidirectional adjacency map, DFS traversal |
| `cleanup/ReleaseDecision.scala` | Allow / Retain ADT with human-readable reasons |
| `cleanup/ReleasePlanner.scala` | Pure stateless release eligibility checker |
| `diagnostics/ScopeSummary.scala` | Structured lifecycle event counts |
| `diagnostics/ScopeDiagnostics.scala` | Per-dataset diagnostic snapshot |
| `PersistenceScope.scala` | Main API: registration, lifecycle, auto-release, close |

---

## Possible future extensions

- **Scope nesting:** child scopes that inherit parent registrations
- **Soft references / eviction hints:** provide guidance to Spark's storage memory manager
- **Logical plan inspection:** optional heuristic warnings when unmanaged datasets appear to depend on managed ones
- **Metrics integration:** emit lifecycle events to Spark's metrics system or external observability backends
- **Async auto-release:** release in a background thread to avoid blocking the driver

---

## License

Apache 2.0
