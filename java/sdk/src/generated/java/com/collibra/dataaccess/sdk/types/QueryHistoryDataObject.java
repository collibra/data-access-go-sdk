package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * An object a statement accessed, with the type and path the source system reported.
 */
@Generated
public class QueryHistoryDataObject {
  /**
   * The data object carrying sourceType and sourcePath.
   */
  private DataObject dataObject;

  /**
   * What the statement did to the object.
   */
  private ActionType action;

  /**
   * The object's type as the source system reports it.
   */
  private String sourceType;

  /**
   * The object's path below the system asset root, as the source system reports it.
   */
  private List<String> sourcePath;

  public QueryHistoryDataObject() {
  }

  public QueryHistoryDataObject(DataObject dataObject, ActionType action, String sourceType,
      List<String> sourcePath) {
    this.dataObject = dataObject;
    this.action = action;
    this.sourceType = sourceType;
    this.sourcePath = sourcePath;
  }

  /**
   * The data object carrying sourceType and sourcePath.
   */
  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * What the statement did to the object.
   */
  public ActionType getAction() {
    return action;
  }

  public void setAction(ActionType action) {
    this.action = action;
  }

  /**
   * The object's type as the source system reports it.
   */
  public String getSourceType() {
    return sourceType;
  }

  public void setSourceType(String sourceType) {
    this.sourceType = sourceType;
  }

  /**
   * The object's path below the system asset root, as the source system reports it.
   */
  public List<String> getSourcePath() {
    return sourcePath;
  }

  public void setSourcePath(List<String> sourcePath) {
    this.sourcePath = sourcePath;
  }

  @Override
  public String toString() {
    return "QueryHistoryDataObject{dataObject='" + dataObject + "', action='" + action + "', sourceType='" + sourceType + "', sourcePath='" + sourcePath + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryDataObject that = (QueryHistoryDataObject) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(action, that.action) &&
        Objects.equals(sourceType, that.sourceType) &&
        Objects.equals(sourcePath, that.sourcePath);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, action, sourceType, sourcePath);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data object carrying sourceType and sourcePath.
     */
    private DataObject dataObject;

    /**
     * What the statement did to the object.
     */
    private ActionType action;

    /**
     * The object's type as the source system reports it.
     */
    private String sourceType;

    /**
     * The object's path below the system asset root, as the source system reports it.
     */
    private List<String> sourcePath;

    public QueryHistoryDataObject build() {
      QueryHistoryDataObject result = new QueryHistoryDataObject();
      result.dataObject = this.dataObject;
      result.action = this.action;
      result.sourceType = this.sourceType;
      result.sourcePath = this.sourcePath;
      return result;
    }

    /**
     * The data object carrying sourceType and sourcePath.
     */
    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * What the statement did to the object.
     */
    public Builder action(ActionType action) {
      this.action = action;
      return this;
    }

    /**
     * The object's type as the source system reports it.
     */
    public Builder sourceType(String sourceType) {
      this.sourceType = sourceType;
      return this;
    }

    /**
     * The object's path below the system asset root, as the source system reports it.
     */
    public Builder sourcePath(List<String> sourcePath) {
      this.sourcePath = sourcePath;
      return this;
    }
  }
}
