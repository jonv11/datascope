package com.jonv11.datascope

import com.jonv11.datascope.core.ResourceId
import com.jonv11.datascope.graph.DependencyGraph
import org.junit.runner.RunWith
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.junit.JUnitRunner

@RunWith(classOf[JUnitRunner])
class DependencyGraphSpec extends AnyFlatSpec with Matchers {

  private def mkId(): ResourceId = ResourceId.generate()

  "DependencyGraph" should "record a direct dependency edge" in {
    val g      = new DependencyGraph()
    val parent = mkId()
    val child  = mkId()
    g.addDependency(parent, child)
    g.directChildren(parent) shouldBe Set(child)
    g.directParents(child) shouldBe Set(parent)
  }

  it should "return empty sets for unknown ids" in {
    val g  = new DependencyGraph()
    val id = mkId()
    g.directChildren(id) shouldBe empty
    g.directParents(id) shouldBe empty
    g.descendantsOf(id) shouldBe empty
    g.ancestorsOf(id) shouldBe empty
  }

  it should "traverse descendants transitively (A -> B -> C)" in {
    val g = new DependencyGraph()
    val a = mkId()
    val b = mkId()
    val c = mkId()
    g.addDependency(a, b)
    g.addDependency(b, c)
    val descendants = g.descendantsOf(a)
    descendants should contain(b)
    descendants should contain(c)
    descendants should have size 2
  }

  it should "traverse ancestors transitively (A -> B -> C, ancestors of C = {A, B})" in {
    val g = new DependencyGraph()
    val a = mkId()
    val b = mkId()
    val c = mkId()
    g.addDependency(a, b)
    g.addDependency(b, c)
    val ancestors = g.ancestorsOf(c)
    ancestors should contain(a)
    ancestors should contain(b)
    ancestors should have size 2
  }

  it should "handle diamond dependencies without duplicates" in {
    // A -> B, A -> C, B -> D, C -> D
    val g = new DependencyGraph()
    val a = mkId()
    val b = mkId()
    val c = mkId()
    val d = mkId()
    g.addDependency(a, b)
    g.addDependency(a, c)
    g.addDependency(b, d)
    g.addDependency(c, d)

    val descendants = g.descendantsOf(a)
    descendants should contain(b)
    descendants should contain(c)
    descendants should contain(d)
    descendants should have size 3  // d appears only once

    val ancestors = g.ancestorsOf(d)
    ancestors should contain(a)
    ancestors should contain(b)
    ancestors should contain(c)
    ancestors should have size 3  // a appears only once
  }

  it should "return only direct children, not transitive" in {
    val g = new DependencyGraph()
    val a = mkId()
    val b = mkId()
    val c = mkId()
    g.addDependency(a, b)
    g.addDependency(b, c)
    g.directChildren(a) shouldBe Set(b)
    g.directChildren(a) should not contain c
  }

  it should "support multiple children per parent" in {
    val g      = new DependencyGraph()
    val parent = mkId()
    val child1 = mkId()
    val child2 = mkId()
    g.addDependency(parent, child1)
    g.addDependency(parent, child2)
    g.directChildren(parent) shouldBe Set(child1, child2)
  }

  it should "support multiple parents per child" in {
    val g      = new DependencyGraph()
    val p1     = mkId()
    val p2     = mkId()
    val child  = mkId()
    g.addDependency(p1, child)
    g.addDependency(p2, child)
    g.directParents(child) shouldBe Set(p1, p2)
  }

  it should "not include the node itself in descendants or ancestors" in {
    val g   = new DependencyGraph()
    val a   = mkId()
    val b   = mkId()
    g.addDependency(a, b)
    g.descendantsOf(a) should not contain a
    g.ancestorsOf(b) should not contain b
  }
}
