package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * A Collibra catalog concept, as a data source declares it on its data object types. A tag
 * synchronization rule is scoped to catalog types rather than to data object types, whose names differ
 * per connector.
 */
@Generated
public enum CatalogType {
  Database,

  Schema,

  Table,

  View,

  Column
}
