package com.jonv11.datascope.graph

import com.jonv11.datascope.core.ResourceId

import scala.collection.mutable

/** Tracks explicit parent-child dependency relationships between managed datasets.
  *
  * Edges are registered when a dataset is derived from one or more managed parents using
  * scope helpers (`derive`, `persist`, etc.). Only relationships between explicitly managed
  * datasets are recorded; arbitrary Spark logical plan lineage is not inspected.
  *
  * The graph is bidirectional: both parent→children and child→parents mappings are maintained
  * to support efficient queries in both directions.
  *
  * Thread safety: all mutating and querying methods are synchronized on `this`. The graph is
  * not a hot path (edges are added at registration time), so coarse synchronisation is fine.
  */
private[datascope] final class DependencyGraph {

  /** parent id → set of direct child ids */
  private val childrenOf = mutable.HashMap.empty[String, mutable.Set[String]]

  /** child id → set of direct parent ids */
  private val parentsOf = mutable.HashMap.empty[String, mutable.Set[String]]

  /** Register a directed dependency edge: `childId` was derived from `parentId`. */
  def addDependency(parentId: ResourceId, childId: ResourceId): Unit = synchronized {
    childrenOf.getOrElseUpdate(parentId.value, mutable.Set.empty).add(childId.value)
    parentsOf.getOrElseUpdate(childId.value, mutable.Set.empty).add(parentId.value)
  }

  /** Direct children of `id`. Returns empty set if `id` has no registered children. */
  def directChildren(id: ResourceId): Set[ResourceId] = synchronized {
    childrenOf.getOrElse(id.value, mutable.Set.empty).map(ResourceId.apply).toSet
  }

  /** Direct parents of `id`. Returns empty set if `id` has no registered parents. */
  def directParents(id: ResourceId): Set[ResourceId] = synchronized {
    parentsOf.getOrElse(id.value, mutable.Set.empty).map(ResourceId.apply).toSet
  }

  /** All transitive descendants of `id` (children, grandchildren, etc.).
    * Does not include `id` itself. Handles diamond dependencies correctly via a visited set.
    */
  def descendantsOf(id: ResourceId): Set[ResourceId] = synchronized {
    val visited = mutable.Set.empty[String]
    def dfs(current: String): Unit =
      childrenOf.getOrElse(current, mutable.Set.empty).foreach { child =>
        if (visited.add(child)) dfs(child)
      }
    dfs(id.value)
    visited.map(ResourceId.apply).toSet
  }

  /** All transitive ancestors of `id` (parents, grandparents, etc.).
    * Does not include `id` itself. Handles diamond dependencies correctly via a visited set.
    */
  def ancestorsOf(id: ResourceId): Set[ResourceId] = synchronized {
    val visited = mutable.Set.empty[String]
    def dfs(current: String): Unit =
      parentsOf.getOrElse(current, mutable.Set.empty).foreach { parent =>
        if (visited.add(parent)) dfs(parent)
      }
    dfs(id.value)
    visited.map(ResourceId.apply).toSet
  }
}
