package com.jonv11.datascope

import com.jonv11.datascope.cleanup.{Allow, ReleasePlanner, Retain}
import com.jonv11.datascope.config.ScopeConfig
import com.jonv11.datascope.core._
import com.jonv11.datascope.diagnostics.{DatasetDiagnostics, ScopeSummary}
import com.jonv11.datascope.graph.DependencyGraph
import com.jonv11.datascope.registry.ScopeRegistry
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.slf4j.{Logger, LoggerFactory}

/** Entry point for creating a managed lifecycle scope.
  *
  * == Usage ==
  * {{{
  * PersistenceScope.use("my-pipeline") { scope =>
  *   val base  = scope.persist(expensiveJoin, name = "base")
  *   val branchA = scope.derive(base, name = "branch-a")(_.filter($"region" === "US"))
  *   val branchB = scope.derive(base, name = "branch-b")(_.filter($"region" === "EU"))
  *
  *   branchA.ds.write.parquet(pathA)
  *   scope.markMaterialized(branchA, reason = "parquet write")
  *
  *   branchB.ds.write.parquet(pathB)
  *   scope.markMaterialized(branchB, reason = "parquet write")
  *   // base is auto-released here because both descendants are materialized
  * }
  * // All remaining owned datasets are released on scope close
  * }}}
  *
  * == Precondition ==
  * An active `SparkSession` must exist before calling `use`. The scope obtains it via
  * `SparkSession.active`, which throws if none is available.
  *
  * == Thread safety ==
  * The scope is designed for single-threaded pipeline code. The internal registry and
  * dependency graph use concurrent data structures, so incidental concurrent access
  * (e.g. accidental captures) is safe, but the scope is not designed as a shared
  * concurrent resource.
  */
object PersistenceScope {
  private val log: Logger = LoggerFactory.getLogger(classOf[PersistenceScope])

  /** Create a scope, run `f` within it, and guarantee cleanup via try/finally.
    *
    * The scope's `close()` method is called in the `finally` block regardless of whether
    * `f` throws an exception. All [[Owned]] datasets that have not been released before
    * scope close will be unpersisted at that point.
    *
    * @param name   A human-readable label for the scope (used in logs and summaries).
    * @param config Optional configuration; sensible defaults apply.
    * @param f      The pipeline body that uses the scope.
    * @return       The value returned by `f`.
    */
  def use[A](
      name: String,
      config: ScopeConfig = ScopeConfig()
  )(f: PersistenceScope => A): A = {
    val spark = SparkSession.active
    val scope = new PersistenceScope(name, config, spark)
    log.info("Opening scope '{}'", name)
    try {
      f(scope)
    } finally {
      scope.close()
    }
  }
}

/** A scoped lifecycle manager for Spark [[Dataset]] / [[org.apache.spark.sql.DataFrame]] persistence.
  *
  * Tracks registered datasets, applies persistence policies, records explicit dependency
  * relationships, and releases resources deterministically. See [[PersistenceScope]] companion
  * for the entry point and usage examples.
  *
  * datascope only manages datasets that are explicitly registered through this scope.
  * It does not inspect arbitrary Spark logical plan lineage or claim to observe Scala
  * variable reachability outside of explicitly managed state.
  */
final class PersistenceScope private[datascope] (
    val name: String,
    val config: ScopeConfig,
    private val spark: SparkSession
) {
  private val log: Logger    = LoggerFactory.getLogger(classOf[PersistenceScope])
  private val registry       = new ScopeRegistry()
  private val graph          = new DependencyGraph()

  // ─── Registration helpers ────────────────────────────────────────────────

  /** Register a dataset with explicit policy and ownership.
    *
    * The persistence policy is applied immediately (calling `.cache()` / `.persist()` on
    * the Dataset is lazy in Spark — it marks the plan but does not trigger computation).
    * For checkpoint policies, only the checkpoint directory is configured here; the caller
    * must invoke `.checkpoint()` / `.localCheckpoint()` on `managed.ds` to trigger the action.
    *
    * @param df        The dataset to register.
    * @param name      Human-readable name for logs and diagnostics.
    * @param policy    How to persist this dataset. Default: [[NoPersistence]].
    * @param ownership Who is responsible for releasing it. Default: [[Owned]].
    * @return          A [[ManagedDataset]] wrapper. Use `managed.ds` for Spark operations.
    */
  def manage[T](
      df: Dataset[T],
      name: String,
      policy: PersistencePolicy = NoPersistence,
      ownership: Ownership = Owned
  ): ManagedDataset[T] = {
    val id           = ResourceId.generate()
    applyPersistencePolicy(df, policy)
    val initialState = if (policy == NoPersistence) Registered else PersistenceApplied
    val md           = ManagedDataset(id, name, df, policy, ownership, Set.empty)
    registry.register(md, initialState)
    log.debug(s"Registered '$name' id=${id.value} policy=$policy ownership=$ownership")
    md
  }

  /** Register and cache a dataset (equivalent to `manage` with [[Cache]] policy). */
  def cache[T](
      df: Dataset[T],
      name: String,
      ownership: Ownership = Owned
  ): ManagedDataset[T] =
    manage(df, name, Cache, ownership)

  /** Register and persist a dataset at the given [[StorageLevel]].
    *
    * Default level is `MEMORY_AND_DISK`.
    */
  def persist[T](
      df: Dataset[T],
      name: String,
      level: StorageLevel = StorageLevel.MEMORY_AND_DISK,
      ownership: Ownership = Owned
  ): ManagedDataset[T] =
    manage(df, name, Persist(level), ownership)

  /** Register a dataset for reliable checkpoint (HDFS-backed).
    *
    * The scope sets the configured checkpoint directory (from [[ScopeConfig.checkpointDir]]).
    * The caller is responsible for calling `managed.ds.checkpoint()` to trigger the action.
    * datascope never calls checkpoint() implicitly — it is a Spark action.
    */
  def checkpoint[T](
      df: Dataset[T],
      name: String,
      ownership: Ownership = Owned
  ): ManagedDataset[T] =
    manage(df, name, CheckpointReliable, ownership)

  /** Register a dataset for local checkpoint (executor local storage).
    *
    * The caller is responsible for calling `managed.ds.localCheckpoint()` to trigger the action.
    */
  def localCheckpoint[T](
      df: Dataset[T],
      name: String,
      ownership: Ownership = Owned
  ): ManagedDataset[T] =
    manage(df, name, CheckpointLocal, ownership)

  // ─── Derive ──────────────────────────────────────────────────────────────

  /** Derive a new managed dataset from a single managed parent, registering the dependency.
    *
    * The dependency edge (parent → child) is recorded in the graph and used by the release
    * planner to determine when the parent can be safely released.
    *
    * {{{
    * val filtered = scope.derive(base, name = "filtered")(_.filter($"active" === true))
    * }}}
    *
    * @param parent    The managed parent dataset.
    * @param name      Name for the derived dataset.
    * @param policy    Persistence policy for the derived dataset.
    * @param transform A function from the parent's Dataset to the child's Dataset.
    * @return          A [[ManagedDataset]] for the derived dataset.
    */
  def derive[P, T](
      parent: ManagedDataset[P],
      name: String,
      policy: PersistencePolicy = NoPersistence
  )(transform: Dataset[P] => Dataset[T]): ManagedDataset[T] = {
    val childDf      = transform(parent.ds)
    val id           = ResourceId.generate()
    applyPersistencePolicy(childDf, policy)
    val initialState = if (policy == NoPersistence) Registered else PersistenceApplied
    val md           = ManagedDataset(id, name, childDf, policy, Owned, Set(parent.id))
    registry.register(md, initialState)
    graph.addDependency(parent.id, id)
    log.debug(s"Derived '$name' from '${parent.name}', id=${id.value}")
    md
  }

  /** Derive a new managed dataset from multiple managed parents, registering all dependency edges.
    *
    * The `transform` is a by-name parameter: the caller constructs the resulting Dataset
    * using any combination of the parents.
    *
    * {{{
    * val joined = scope.derive(Seq(left, right), name = "joined", NoPersistence) {
    *   left.ds.join(right.ds, "id")
    * }
    * }}}
    *
    * Note: Scala 2.12 does not allow two overloaded methods to both define default arguments.
    * The single-parent [[derive]] carries the default for `policy`; this multi-parent overload
    * requires an explicit `policy` argument. Pass [[NoPersistence]] for the common case.
    *
    * @param parents   The managed parent datasets.
    * @param name      Name for the derived dataset.
    * @param policy    Persistence policy for the derived dataset (no default — see note above).
    * @param transform A by-name expression producing the child Dataset.
    * @return          A [[ManagedDataset]] for the derived dataset.
    */
  def derive[T](
      parents: Seq[ManagedDataset[_]],
      name: String,
      policy: PersistencePolicy
  )(transform: => Dataset[T]): ManagedDataset[T] = {
    val childDf      = transform
    val id           = ResourceId.generate()
    val parentIds    = parents.map(_.id).toSet
    applyPersistencePolicy(childDf, policy)
    val initialState = if (policy == NoPersistence) Registered else PersistenceApplied
    val md           = ManagedDataset(id, name, childDf, policy, Owned, parentIds)
    registry.register(md, initialState)
    parents.foreach(p => graph.addDependency(p.id, id))
    log.debug(s"Derived '$name' from [${parents.map(_.name).mkString(", ")}], id=${id.value}")
    md
  }

  // ─── Lifecycle ───────────────────────────────────────────────────────────

  /** Declare that a Spark action has been run against this dataset and it is now materialized.
    *
    * This call does NOT trigger any Spark action itself. It updates the dataset's lifecycle
    * state to [[Materialized]] and, if auto-release is enabled, checks whether any of its
    * managed parents can now be safely released.
    *
    * @param managed The dataset to mark.
    * @param reason  Optional description of what action was run (e.g. "parquet write", "count").
    */
  def markMaterialized(managed: ManagedDataset[_], reason: String = ""): Unit = {
    val ts = System.currentTimeMillis()
    registry.updateState(managed.id, Materialized(reason, ts))
    log.debug(s"Marked '${managed.name}' materialized: reason='$reason'")
    if (config.autoReleaseEnabled) {
      triggerAutoRelease(managed.id)
    }
  }

  /** Explicitly release a managed dataset, calling `unpersist` on it immediately.
    *
    * This is idempotent: calling `release` on an already-released dataset is a no-op.
    * [[Borrowed]] datasets can still be passed here — the call is a no-op for them.
    *
    * @param managed The dataset to release.
    */
  def release(managed: ManagedDataset[_]): Unit = {
    registry.get(managed.id) match {
      case None =>
        log.warn("release() called on '{}' which is not in the registry", managed.name)
      case Some(entry) if entry.ownership == Borrowed =>
        log.debug("release() skipped for borrowed dataset '{}'", managed.name)
      case Some(entry) =>
        entry.state match {
          case Released(_, _) =>
            log.debug("'{}' already released, skipping", managed.name)
          case _ =>
            doUnpersist(entry.dsRef, entry.policy)
            registry.updateState(managed.id, Released(Explicit, System.currentTimeMillis()))
            log.info("Explicitly released '{}'", managed.name)
        }
    }
  }

  // ─── Diagnostics ─────────────────────────────────────────────────────────

  /** Return a diagnostic snapshot for every managed dataset in this scope.
    *
    * Each entry includes the current lifecycle state and the planner's release decision
    * as of this moment. Safe to call at any point during scope execution.
    */
  def diagnostics: List[DatasetDiagnostics] =
    registry.snapshot.map { entry =>
      val decision = ReleasePlanner.canRelease(entry.id, registry, graph)
      DatasetDiagnostics(
        id              = entry.id,
        name            = entry.name,
        policy          = entry.policy,
        ownership       = entry.ownership,
        parents         = entry.parentIds,
        state           = entry.state,
        releaseDecision = Some(decision)
      )
    }

  /** Compute and return the current [[ScopeSummary]].
    *
    * The summary counts reflect the state at the moment of the call. It is also emitted
    * automatically to the log when the scope closes.
    */
  def summary: ScopeSummary = {
    val all      = registry.snapshot
    val released = all.collect { case e if e.state.isInstanceOf[Released] => e.state.asInstanceOf[Released] }

    val suspicious = detectSuspiciousStates(all)

    ScopeSummary(
      scopeName              = name,
      totalManaged           = all.size,
      ownedCount             = all.count(_.ownership == Owned),
      borrowedCount          = all.count(_.ownership == Borrowed),
      sharedCount            = all.count(_.ownership == Shared),
      persistedCount         = all.count(e => isPersistPolicy(e.policy)),
      checkpointedCount      = all.count(e => isCheckpointPolicy(e.policy)),
      materializedCount      = all.count(_.state.isInstanceOf[Materialized]),
      explicitReleaseCount   = released.count(_.trigger == Explicit),
      autoReleaseCount       = released.count(_.trigger == AutoRelease),
      scopeCloseReleaseCount = released.count(_.trigger == ScopeClose),
      borrowedSkippedCount   = all.count(e => e.ownership == Borrowed && !e.state.isInstanceOf[Released]),
      suspiciousStates       = suspicious
    )
  }

  // ─── Internal ────────────────────────────────────────────────────────────

  /** Close the scope: release all [[Owned]] datasets that have not already been released.
    *
    * This is called by [[PersistenceScope.use]] in a `finally` block and should not normally
    * be called directly.
    */
  private[datascope] def close(): Unit = {
    log.info("Closing scope '{}'", name)
    val toRelease = registry.snapshot.filter { e =>
      (e.ownership == Owned || e.ownership == Shared) && !e.state.isInstanceOf[Released]
    }
    toRelease.foreach { entry =>
      doUnpersist(entry.dsRef, entry.policy)
      registry.updateState(entry.id, Released(ScopeClose, System.currentTimeMillis()))
      log.debug("Scope-close released '{}'", entry.name)
    }
    val s = summary
    log.info("\n{}", s.formatted)
  }

  // ─── Private helpers ─────────────────────────────────────────────────────

  private def applyPersistencePolicy(ds: Dataset[_], policy: PersistencePolicy): Unit =
    policy match {
      case NoPersistence => // nothing to do

      case Cache =>
        ds.cache()

      case Persist(level) =>
        ds.persist(level)

      case PersistThenCheckpoint(level) =>
        ds.persist(level)

      case CheckpointReliable =>
        // Set checkpoint directory if configured; the user triggers the action themselves
        config.checkpointDir.foreach(spark.sparkContext.setCheckpointDir)

      case CheckpointLocal =>
        // Nothing to configure here; the user triggers localCheckpoint() themselves
    }

  /** Unpersist a dataset according to its policy. No-op for non-persisted policies.
    * Idempotent — safe to call multiple times.
    */
  private def doUnpersist(ds: Dataset[_], policy: PersistencePolicy): Unit =
    policy match {
      case NoPersistence =>
        // nothing persisted; nothing to release

      case CheckpointReliable | CheckpointLocal =>
        // Spark has no API to "un-checkpoint" a dataset; the data remains in the checkpoint
        // directory until it is cleaned up externally. We simply stop tracking it.

      case _ =>
        ds.unpersist(config.blockingUnpersist)
    }

  /** After a dataset is materialized, walk up to its direct parents and attempt auto-release
    * on each one. Only [[Owned]] parents that pass the planner check are released.
    */
  private def triggerAutoRelease(materializedId: ResourceId): Unit =
    graph.directParents(materializedId).foreach { parentId =>
      ReleasePlanner.canRelease(parentId, registry, graph) match {
        case Allow(reason) =>
          registry.get(parentId).foreach { parentEntry =>
            if (parentEntry.ownership == Owned) {
              doUnpersist(parentEntry.dsRef, parentEntry.policy)
              registry.updateState(parentId, Released(AutoRelease, System.currentTimeMillis()))
              log.info(s"Auto-released '${parentEntry.name}': $reason")
              // Recurse: releasing this parent may unblock its own parents
              triggerAutoRelease(parentId)
            }
          }
        case Retain(reason) =>
          log.debug(s"Retained '${registry.get(parentId).map(_.name).getOrElse("?")}': $reason")
      }
    }

  private def isPersistPolicy(p: PersistencePolicy): Boolean = p match {
    case Cache | _: Persist | _: PersistThenCheckpoint => true
    case _                                              => false
  }

  private def isCheckpointPolicy(p: PersistencePolicy): Boolean = p match {
    case CheckpointReliable | CheckpointLocal | _: PersistThenCheckpoint => true
    case _                                                                => false
  }

  private def detectSuspiciousStates(entries: List[com.jonv11.datascope.registry.RegistryEntry]): List[String] = {
    val warnings = List.newBuilder[String]

    // Checkpoint datasets that were never materialized
    entries.foreach { e =>
      if (isCheckpointPolicy(e.policy) && !e.state.isInstanceOf[Materialized] && !e.state.isInstanceOf[Released]) {
        warnings += s"'${e.name}' has checkpoint policy but was never marked materialized — checkpoint() may not have been called"
      }
    }

    // Owned datasets with active persist that survived to close without being materialized
    entries.foreach { e =>
      if (e.ownership == Owned && isPersistPolicy(e.policy) && e.state == PersistenceApplied) {
        warnings += s"'${e.name}' was persisted but never materialized — consider calling markMaterialized after the first action"
      }
    }

    warnings.result()
  }
}
