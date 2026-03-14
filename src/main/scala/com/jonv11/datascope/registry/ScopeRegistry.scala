package com.jonv11.datascope.registry

import com.jonv11.datascope.core._
import org.apache.spark.sql.Dataset

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import scala.collection.JavaConverters._

/** Internal registry entry for a single managed dataset.
  *
  * Holds a type-erased reference to the underlying Dataset so that the registry can
  * store heterogeneous `Dataset[_]` values and invoke `unpersist()` without type parameters.
  * Mutable lifecycle state is stored in an `AtomicReference` to allow lock-free CAS updates
  * from concurrent threads.
  *
  * This class is package-private and not part of the public API.
  */
private[datascope] final class RegistryEntry(
    val id: ResourceId,
    val name: String,
    val policy: PersistencePolicy,
    val ownership: Ownership,
    val parentIds: Set[ResourceId],
    val dsRef: Dataset[_],
    initialState: LifecycleState
) {
  private val stateRef: AtomicReference[LifecycleState] =
    new AtomicReference[LifecycleState](initialState)

  def state: LifecycleState = stateRef.get()

  def updateState(newState: LifecycleState): Unit = stateRef.set(newState)
}

/** Thread-safe registry of all datasets managed within a single [[com.jonv11.datascope.PersistenceScope]].
  *
  * Uses a `ConcurrentHashMap` for safe concurrent insertion and lookup, combined with
  * per-entry `AtomicReference` for lock-free state transitions.
  *
  * Note: the registry is intentionally not synchronized at the collection level for read
  * operations; individual entries are atomic. This is sufficient for the expected usage
  * pattern where datasets are registered on a single thread and lifecycle state is updated
  * from lifecycle calls (which may overlap but are idempotent).
  */
private[datascope] final class ScopeRegistry {
  private val entries = new ConcurrentHashMap[String, RegistryEntry]()

  /** Register a new managed dataset. Replaces any existing entry with the same id (idempotent). */
  def register[T](md: ManagedDataset[T], initialState: LifecycleState = Registered): Unit = {
    val entry = new RegistryEntry(
      id           = md.id,
      name         = md.name,
      policy       = md.policy,
      ownership    = md.ownership,
      parentIds    = md.parentIds,
      dsRef        = md.ds,
      initialState = initialState
    )
    entries.put(md.id.value, entry)
  }

  /** Look up an entry by resource id. Returns None if not registered. */
  def get(id: ResourceId): Option[RegistryEntry] =
    Option(entries.get(id.value))

  /** Update the lifecycle state of a registered entry. No-op if the id is not found. */
  def updateState(id: ResourceId, newState: LifecycleState): Unit =
    Option(entries.get(id.value)).foreach(_.updateState(newState))

  /** Return a point-in-time snapshot of all registered entries. */
  def snapshot: List[RegistryEntry] =
    entries.values().asScala.toList

  /** Total number of registered datasets. */
  def size: Int = entries.size()
}
