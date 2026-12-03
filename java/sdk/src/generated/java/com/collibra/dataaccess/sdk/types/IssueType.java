package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * Possible issue types.
 */
@Generated
public enum IssueType {
  AccessControlSync,

  /**
   * Raised when an identity in the WHO list has no account in a data source linked to the access control.
   */
  AccessControlNoAccount,

  /**
   * Raised when the WHO-scope ABAC rule recalculation failed for an access control.
   */
  AccessControlWhoAbacCalculation,

  /**
   * Raised when the WHAT-scope ABAC rule recalculation failed for an access control.
   */
  AccessControlWhatAbacCalculation,

  /**
   * Raised when the Collibra catalog system asset assigned to a data object was deleted.
   */
  DataObjectCatalogSystemDeleted,

  /**
   * Raised when a filter rule references a column by name that does not exist on one of the tables the filter applies to.
   */
  AccessControlFilterColumnNotApplicableToTable,

  /**
   * Raised when an imported WHO link was left out because it would close an inheritance cycle.
   */
  AccessControlWhoCycle,

  /**
   * Raised when the delegated OAuth credential of a data source needs a data source owner to reconnect it or to update its client secret.
   */
  DataSourceCredentialInvalid,

  /**
   * Raised during export when a filter rule references a column, by name or by tag, that a table lacks. Warning: the rule is left out on that table and the other rules still apply; for a tag the resource is `tag:<key>[=<value>]`, raised when no column of the table carries the tag. Error: no filter rule applies to the table, including when ambiguous tag matches leave no rule.
   */
  AccessControlFilterRuleNotApplicableToTable,

  /**
   * Raised during export when a filter rule references a column by tag and more than one column of a table carries it. The rule is left out on that table instead of guessing the column; the matching columns per table are in the structured error.
   */
  AccessControlFilterRuleAmbiguousColumn,

  /**
   * Raised when a from-target import could not take a WHO change made directly in the data source over into the access control. Warning: a beneficiary was left out or could not be removed. Error: a link limit or an inheritance cycle stopped it.
   */
  AccessControlWhoDrift
}
