package com.jonv11.datascope.core

/** Declares the lifecycle ownership relationship between a dataset and its containing scope.
  *
  * Ownership determines whether the scope is allowed to release a dataset automatically
  * or during scope close.
  */
sealed trait Ownership

/** The scope owns this dataset: it may auto-release it when safe and must clean it up on close.
  * This is the default for all datasets registered through scope helpers.
  */
case object Owned extends Ownership

/** The scope tracks this dataset but does not own it: it will never release it, neither
  * automatically nor on scope close. Use this for datasets that are owned by an outer
  * scope or by external code.
  */
case object Borrowed extends Ownership

/** The scope shares responsibility for this dataset with other participants.
  * Conservative release semantics apply: the scope will not release it without explicit
  * confirmation through all live descendant chains being stabilized.
  */
case object Shared extends Ownership
