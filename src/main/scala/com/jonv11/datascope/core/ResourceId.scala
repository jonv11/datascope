package com.jonv11.datascope.core

import java.util.UUID

/** Typed, opaque identifier for a managed dataset within a [[com.jonv11.datascope.PersistenceScope]].
  *
  * Implemented as an AnyVal value class to avoid boxing overhead in the common case.
  */
final class ResourceId(val value: String) extends AnyVal {
  override def toString: String = s"ResourceId($value)"
}

object ResourceId {
  /** Generate a new globally-unique resource id. */
  def generate(): ResourceId = new ResourceId(UUID.randomUUID().toString)

  /** Construct a resource id from an existing string value (e.g. for testing). */
  def apply(value: String): ResourceId = new ResourceId(value)
}
