package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object update the data sources linked to the access control.
 */
@Generated
public class AccessControlDataSourceInput {
  /**
   * The ID of the data source
   */
  private String dataSource;

  /**
   * The technical type of how this access control is represented in the underlying system. For masks this represents the masking method to use.
   */
  private String type;

  public AccessControlDataSourceInput() {
  }

  public AccessControlDataSourceInput(String dataSource, String type) {
    this.dataSource = dataSource;
    this.type = type;
  }

  /**
   * The ID of the data source
   */
  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The technical type of how this access control is represented in the underlying system. For masks this represents the masking method to use.
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "AccessControlDataSourceInput{dataSource='" + dataSource + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlDataSourceInput that = (AccessControlDataSourceInput) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(type, that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, type);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data source
     */
    private String dataSource;

    /**
     * The technical type of how this access control is represented in the underlying system. For masks this represents the masking method to use.
     */
    private String type;

    public AccessControlDataSourceInput build() {
      AccessControlDataSourceInput result = new AccessControlDataSourceInput();
      result.dataSource = this.dataSource;
      result.type = this.type;
      return result;
    }

    /**
     * The ID of the data source
     */
    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The technical type of how this access control is represented in the underlying system. For masks this represents the masking method to use.
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }
  }
}
