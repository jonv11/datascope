package com.jonv11.datascope.core

import org.apache.spark.storage.StorageLevel

/** Describes how a managed dataset should be persisted within a scope.
  *
  * The policy is applied eagerly when the dataset is registered (for cache/persist variants),
  * but actual materialization only happens when the caller triggers a Spark action.
  * Checkpoint policies require the caller to invoke `.checkpoint()` / `.localCheckpoint()`
  * on the underlying dataset directly — see [[com.jonv11.datascope.PersistenceScope]] docs.
  */
sealed trait PersistencePolicy

/** No persistence is applied; the dataset is tracked only for dependency purposes. */
case object NoPersistence extends PersistencePolicy

/** Persist at the default memory-and-disk level (equivalent to `Dataset.cache()`). */
case object Cache extends PersistencePolicy

/** Persist at an explicit [[StorageLevel]]. */
case class Persist(level: StorageLevel) extends PersistencePolicy

/** Track for reliable checkpoint (HDFS-backed).
  *
  * The scope will set the configured checkpoint directory, but the caller is responsible
  * for invoking `managed.ds.checkpoint()` to trigger the action. This keeps actions explicit.
  */
case object CheckpointReliable extends PersistencePolicy

/** Track for local checkpoint (executor local storage, faster but not fault-tolerant).
  *
  * The caller is responsible for invoking `managed.ds.localCheckpoint()`.
  */
case object CheckpointLocal extends PersistencePolicy

/** Persist at a given storage level first (to serve downstream reads), then the caller
  * should checkpoint to cut the lineage. Useful for long-lineage pipelines that need
  * both fast re-reads and eventual lineage truncation.
  */
case class PersistThenCheckpoint(level: StorageLevel) extends PersistencePolicy
