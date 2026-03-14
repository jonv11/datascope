package com.jonv11.datascope.cleanup

import com.jonv11.datascope.core._
import com.jonv11.datascope.graph.DependencyGraph
import com.jonv11.datascope.registry.ScopeRegistry

/** Determines whether a managed dataset is eligible for release.
  *
  * The planner is a pure, stateless object. It reads the registry and graph but never
  * mutates them. Callers are responsible for applying the decision (calling `unpersist`
  * and updating the registry state).
  *
  * == Release rules (evaluated in order) ==
  *
  * 1. Dataset not in registry → Allow (nothing to release).
  * 2. Dataset is [[Borrowed]] → Retain (scope never releases borrowed resources).
  * 3. Dataset is already [[Released]] → Allow (idempotent).
  * 4. Dataset has no managed descendants → Allow (no dependents, safe to release).
  * 5. All managed descendants are [[Materialized]] or [[Released]] → Allow (all stable).
  * 6. Any managed descendant is still live (Registered or PersistenceApplied) → Retain.
  * 7. Default → Retain (conservative fallback; should not normally be reached).
  */
private[datascope] object ReleasePlanner {

  /** Evaluate whether the dataset identified by `id` may be released.
    *
    * @param id       The resource to evaluate.
    * @param registry The scope's registry (read-only use).
    * @param graph    The scope's dependency graph (read-only use).
    * @return         [[Allow]] with a reason if release is safe; [[Retain]] with a reason otherwise.
    */
  def canRelease(
      id: ResourceId,
      registry: ScopeRegistry,
      graph: DependencyGraph
  ): ReleaseDecision =
    registry.get(id) match {
      case None =>
        Allow("not in registry")

      case Some(entry) if entry.ownership == Borrowed =>
        Retain("borrowed resource")

      case Some(entry) =>
        entry.state match {
          case Released(_, _) =>
            Allow("already released")

          case _ =>
            val descendants = graph.descendantsOf(id)
            if (descendants.isEmpty) {
              Allow("no managed descendants")
            } else {
              // A descendant is "live" if it is neither Materialized nor Released
              val liveDescendants = descendants.filter { descId =>
                registry.get(descId).exists { descEntry =>
                  descEntry.state match {
                    case Materialized(_, _) | Released(_, _) => false
                    case _                                    => true
                  }
                }
              }
              if (liveDescendants.isEmpty) {
                Allow("all managed descendants are stabilized")
              } else {
                val names = liveDescendants
                  .flatMap(registry.get(_).map(_.name))
                  .mkString(", ")
                Retain(s"live descendant(s) still need it: $names")
              }
            }
        }
    }
}
