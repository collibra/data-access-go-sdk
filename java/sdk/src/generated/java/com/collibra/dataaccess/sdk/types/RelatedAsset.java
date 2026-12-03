package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * An asset returned from a relation traversal, with the fields needed to render it without further recursive lookups.
 */
@Generated
public class RelatedAsset {
  private String id;

  private String displayName;

  private AssetType type;

  /**
   * The data objects in Data Access that map to this asset, if any.
   */
  private List<DataObject> dataObjects;

  public RelatedAsset() {
  }

  public RelatedAsset(String id, String displayName, AssetType type, List<DataObject> dataObjects) {
    this.id = id;
    this.displayName = displayName;
    this.type = type;
    this.dataObjects = dataObjects;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public String getDisplayName() {
    return displayName;
  }

  public void setDisplayName(String displayName) {
    this.displayName = displayName;
  }

  public AssetType getType() {
    return type;
  }

  public void setType(AssetType type) {
    this.type = type;
  }

  /**
   * The data objects in Data Access that map to this asset, if any.
   */
  public List<DataObject> getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(List<DataObject> dataObjects) {
    this.dataObjects = dataObjects;
  }

  @Override
  public String toString() {
    return "RelatedAsset{id='" + id + "', displayName='" + displayName + "', type='" + type + "', dataObjects='" + dataObjects + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RelatedAsset that = (RelatedAsset) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(displayName, that.displayName) &&
        Objects.equals(type, that.type) &&
        Objects.equals(dataObjects, that.dataObjects);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, displayName, type, dataObjects);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private String displayName;

    private AssetType type;

    /**
     * The data objects in Data Access that map to this asset, if any.
     */
    private List<DataObject> dataObjects;

    public RelatedAsset build() {
      RelatedAsset result = new RelatedAsset();
      result.id = this.id;
      result.displayName = this.displayName;
      result.type = this.type;
      result.dataObjects = this.dataObjects;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder displayName(String displayName) {
      this.displayName = displayName;
      return this;
    }

    public Builder type(AssetType type) {
      this.type = type;
      return this;
    }

    /**
     * The data objects in Data Access that map to this asset, if any.
     */
    public Builder dataObjects(List<DataObject> dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }
  }
}
