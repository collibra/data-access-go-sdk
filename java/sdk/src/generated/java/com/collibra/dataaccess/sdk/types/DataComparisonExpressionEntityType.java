package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible ways to reference a data object.
 */
@Generated
public enum DataComparisonExpressionEntityType {
  /**
   * Reference will happen through data object ID.
   */
  DataObject,

  /**
   * Reference will happen through the column name.
   */
  ColumnReferenceByName,

  /**
   * Reference will happen through a tag: the column of each table that carries the tag key (and value, when set). A table where no column, or more than one column, carries it does not get the rule.
   */
  ColumnReferenceByTag
}
