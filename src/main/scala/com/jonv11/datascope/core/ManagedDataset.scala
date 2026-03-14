package com.jonv11.datascope.core

import org.apache.spark.sql.Dataset

/** A thin, typed wrapper that attaches lifecycle metadata to a Spark [[Dataset]].
  *
  * `ManagedDataset` is intentionally minimal: it does not mirror the Spark Dataset API.
  * The caller continues to use `managed.ds` for all Spark transformations and actions.
  * Lifecycle decisions are made through the enclosing [[com.jonv11.datascope.PersistenceScope]].
  *
  * The wrapper itself is immutable. Mutable lifecycle state is maintained separately in the
  * [[com.jonv11.datascope.registry.ScopeRegistry]].
  *
  * @tparam T    Row type of the underlying Dataset.
  * @param id        Unique identifier within the owning scope.
  * @param name      Human-readable name for logging and diagnostics.
  * @param ds        The underlying Spark Dataset.
  * @param policy    How this dataset should be persisted.
  * @param ownership Whether the scope owns, borrows, or shares this dataset.
  * @param parentIds IDs of managed datasets that this one was derived from.
  */
case class ManagedDataset[T](
    id: ResourceId,
    name: String,
    ds: Dataset[T],
    policy: PersistencePolicy,
    ownership: Ownership,
    parentIds: Set[ResourceId]
)
