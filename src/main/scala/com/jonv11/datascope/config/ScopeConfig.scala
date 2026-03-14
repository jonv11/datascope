package com.jonv11.datascope.config

/** Configuration for a [[com.jonv11.datascope.PersistenceScope]].
  *
  * All parameters have safe defaults. Override only what you need.
  *
  * @param autoReleaseEnabled   When true, the scope will automatically release Owned parent
  *                             datasets once all of their managed descendants have been
  *                             materialized. This is conservative: a parent is never released
  *                             unless the planner can prove no live descendant still needs it.
  *                             Default: true.
  * @param blockingUnpersist    When true, `unpersist(blocking = true)` is used during release,
  *                             guaranteeing the RDD blocks are removed before the call returns.
  *                             Useful for tightly-memory-constrained pipelines at the cost of
  *                             additional synchronisation overhead. Default: false.
  * @param checkpointDir        Checkpoint directory used when a dataset is registered with
  *                             [[com.jonv11.datascope.core.CheckpointReliable]] policy.
  *                             Required if any CheckpointReliable datasets are registered.
  */
case class ScopeConfig(
    autoReleaseEnabled: Boolean = true,
    blockingUnpersist: Boolean = false,
    checkpointDir: Option[String] = None
)
