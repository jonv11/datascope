package com.jonv11.datascope.core

/** What caused a managed dataset to be released. */
sealed trait ReleaseTrigger

/** The caller invoked `scope.release(managed)` directly. */
case object Explicit extends ReleaseTrigger

/** The scope determined the dataset was safe to release automatically after descendant
  * stabilization (conservative auto-release).
  */
case object AutoRelease extends ReleaseTrigger

/** The dataset was released during scope close because it had not been released earlier. */
case object ScopeClose extends ReleaseTrigger

/** The lifecycle state of a managed dataset.
  *
  * States progress forward; a dataset never moves backwards in its lifecycle.
  * The terminal states are [[Materialized]] (logically complete, may still be in cache)
  * and [[Released]] (unpersisted, no longer tracked as live).
  */
sealed trait LifecycleState

/** Dataset has been registered with the scope but no persistence has been applied yet. */
case object Registered extends LifecycleState

/** Persistence has been applied (`.cache()` / `.persist()` called), but no Spark action
  * has been triggered yet — the data is not yet in memory/disk.
  */
case object PersistenceApplied extends LifecycleState

/** The caller has explicitly declared that an action was run against this dataset and the
  * data is now materialized (e.g. written to parquet, collected, counted).
  *
  * @param reason   Human-readable description of what triggered materialization.
  * @param timestamp Wall-clock time of the declaration (System.currentTimeMillis).
  */
case class Materialized(reason: String, timestamp: Long) extends LifecycleState

/** The dataset has been unpersisted and is no longer live.
  *
  * @param trigger  What caused the release.
  * @param timestamp Wall-clock time of release (System.currentTimeMillis).
  */
case class Released(trigger: ReleaseTrigger, timestamp: Long) extends LifecycleState
