package com.jonv11.datascope

import com.jonv11.datascope.cleanup.{Allow, ReleasePlanner, Retain}
import com.jonv11.datascope.core._
import com.jonv11.datascope.graph.DependencyGraph
import com.jonv11.datascope.registry.ScopeRegistry
import org.apache.spark.storage.StorageLevel
import org.junit.runner.RunWith
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.junit.JUnitRunner

/** Unit tests for [[ReleasePlanner]].
  *
  * These tests use a real [[ScopeRegistry]] and [[DependencyGraph]] but do not require a
  * SparkSession — a null Dataset reference is sufficient because the planner only reads
  * metadata (state, ownership) and never calls methods on the Dataset.
  */
@RunWith(classOf[JUnitRunner])
class ReleasePlannerSpec extends AnyFlatSpec with Matchers {

  // Helper: build a ManagedDataset stub with a null Dataset reference.
  // The planner never dereferences the Dataset, so null is safe in unit tests.
  private def md[T](
      id: ResourceId,
      name: String,
      ownership: Ownership = Owned,
      parents: Set[ResourceId] = Set.empty
  ): ManagedDataset[T] =
    ManagedDataset[T](id, name, null.asInstanceOf[org.apache.spark.sql.Dataset[T]], NoPersistence, ownership, parents)

  private def mkId(): ResourceId = ResourceId.generate()

  "ReleasePlanner" should "allow release of a dataset not in the registry" in {
    val registry = new ScopeRegistry()
    val graph    = new DependencyGraph()
    val id       = mkId()
    ReleasePlanner.canRelease(id, registry, graph) shouldBe a[Allow]
  }

  it should "retain a Borrowed dataset" in {
    val registry = new ScopeRegistry()
    val graph    = new DependencyGraph()
    val id       = mkId()
    registry.register(md(id, "borrowed", ownership = Borrowed))
    val decision = ReleasePlanner.canRelease(id, registry, graph)
    decision shouldBe a[Retain]
    decision.reason should include("borrowed")
  }

  it should "allow release of an already-released dataset" in {
    val registry = new ScopeRegistry()
    val graph    = new DependencyGraph()
    val id       = mkId()
    registry.register(md(id, "done"))
    registry.updateState(id, Released(Explicit, System.currentTimeMillis()))
    ReleasePlanner.canRelease(id, registry, graph) shouldBe a[Allow]
  }

  it should "allow release of a dataset with no managed descendants" in {
    val registry = new ScopeRegistry()
    val graph    = new DependencyGraph()
    val id       = mkId()
    registry.register(md(id, "leaf"))
    ReleasePlanner.canRelease(id, registry, graph) shouldBe a[Allow]
  }

  it should "retain a dataset whose descendant is still Registered (live)" in {
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val childId   = mkId()
    registry.register(md(parentId, "parent"))
    registry.register(md(childId, "child"))
    registry.updateState(parentId, PersistenceApplied)
    // child stays in Registered state (live)
    graph.addDependency(parentId, childId)
    val decision = ReleasePlanner.canRelease(parentId, registry, graph)
    decision shouldBe a[Retain]
    decision.reason should include("child")
  }

  it should "retain a dataset whose descendant has PersistenceApplied (still live)" in {
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val childId   = mkId()
    registry.register(md(parentId, "parent"))
    registry.register(md(childId, "child"))
    registry.updateState(childId, PersistenceApplied)
    graph.addDependency(parentId, childId)
    ReleasePlanner.canRelease(parentId, registry, graph) shouldBe a[Retain]
  }

  it should "allow release when all descendants are Materialized" in {
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val childId   = mkId()
    registry.register(md(parentId, "parent"))
    registry.register(md(childId, "child"))
    registry.updateState(childId, Materialized("written", System.currentTimeMillis()))
    graph.addDependency(parentId, childId)
    ReleasePlanner.canRelease(parentId, registry, graph) shouldBe a[Allow]
  }

  it should "allow release when all descendants are Released" in {
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val childId   = mkId()
    registry.register(md(parentId, "parent"))
    registry.register(md(childId, "child"))
    registry.updateState(childId, Released(Explicit, System.currentTimeMillis()))
    graph.addDependency(parentId, childId)
    ReleasePlanner.canRelease(parentId, registry, graph) shouldBe a[Allow]
  }

  it should "allow release when descendants are a mix of Materialized and Released" in {
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val child1Id  = mkId()
    val child2Id  = mkId()
    registry.register(md(parentId, "parent"))
    registry.register(md(child1Id, "child1"))
    registry.register(md(child2Id, "child2"))
    registry.updateState(child1Id, Materialized("write", System.currentTimeMillis()))
    registry.updateState(child2Id, Released(ScopeClose, System.currentTimeMillis()))
    graph.addDependency(parentId, child1Id)
    graph.addDependency(parentId, child2Id)
    ReleasePlanner.canRelease(parentId, registry, graph) shouldBe a[Allow]
  }

  it should "retain when at least one of several descendants is still live" in {
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val child1Id  = mkId()
    val child2Id  = mkId()
    registry.register(md(parentId, "parent"))
    registry.register(md(child1Id, "child1"))
    registry.register(md(child2Id, "child2"))
    registry.updateState(child1Id, Materialized("write", System.currentTimeMillis()))
    // child2 stays Registered (live)
    graph.addDependency(parentId, child1Id)
    graph.addDependency(parentId, child2Id)
    ReleasePlanner.canRelease(parentId, registry, graph) shouldBe a[Retain]
  }

  it should "allow release of a transitive parent when all transitive descendants are stabilized" in {
    // grandparent -> parent -> child; child is materialized, parent and grandparent should both be releasable
    val registry       = new ScopeRegistry()
    val graph          = new DependencyGraph()
    val grandparentId  = mkId()
    val parentId       = mkId()
    val childId        = mkId()
    registry.register(md(grandparentId, "grandparent"))
    registry.register(md(parentId, "parent"))
    registry.register(md(childId, "child"))
    registry.updateState(childId, Materialized("write", System.currentTimeMillis()))
    graph.addDependency(grandparentId, parentId)
    graph.addDependency(parentId, childId)

    // grandparent has one transitive descendant that is live: parent itself
    // But parent is Registered (live), so grandparent should be Retained
    ReleasePlanner.canRelease(grandparentId, registry, graph) shouldBe a[Retain]

    // After parent is materialized too, grandparent can be released
    registry.updateState(parentId, Materialized("inferred", System.currentTimeMillis()))
    ReleasePlanner.canRelease(grandparentId, registry, graph) shouldBe a[Allow]
  }

  it should "prefer retaining over releasing when in doubt (conservative default)" in {
    // A Shared dataset with a live descendant must be retained
    val registry  = new ScopeRegistry()
    val graph     = new DependencyGraph()
    val parentId  = mkId()
    val childId   = mkId()
    registry.register(md(parentId, "shared-parent", ownership = Shared))
    registry.register(md(childId, "child"))
    graph.addDependency(parentId, childId)
    ReleasePlanner.canRelease(parentId, registry, graph) shouldBe a[Retain]
  }
}
