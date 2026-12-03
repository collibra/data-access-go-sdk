package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The different comparison operators.
 */
@Generated
public enum AbacComparisonExpressionComparisonOperator {
  /**
   * To compare the operands with the equals (=) operator.
   */
  PropertyEquals,

  /**
   * To check if the given value is in a list of values.
   */
  PropertyIn,

  /**
   * To check if the object has the tag directly.
   */
  HasTag,

  /**
   * To check if the object, or any of its ancestors, has a certain tag.
   */
  InheritsTag,

  /**
   * To check if the object, or any of its descendants, has a certain tag.
   */
  ContainsTag,

  /**
   * To check if the value start with a certain string.
   */
  PropertyStartsWith,

  /**
   * To check if the value ends with a certain string.
   */
  PropertyEndsWith,

  /**
   * To check if the value contains a certain string.
   */
  PropertyContains,

  /**
   * To check if a direct child of the object has one of the given values for the property named by the leftOperand (case-insensitive). Only `name` is supported for now. WHAT rules only.
   */
  ContainsChild,

  /**
   * To check if a direct child of the object has a certain tag; a tag on the object itself does not count. WHAT rules only. The leftOperand is the tag key; the rightOperand is the tag value or values.
   */
  ContainsChildWithTag
}
