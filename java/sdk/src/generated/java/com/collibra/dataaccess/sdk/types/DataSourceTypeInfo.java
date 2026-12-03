package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataSourceTypeInfo {
  /**
   * The ID of the data source
   */
  private String dataSource;

  /**
   * The technical type of how this access control is represented in the underlying system. For masks this represents the masking method to use.
   */
  private String accessControlType;

  public DataSourceTypeInfo() {
  }

  public DataSourceTypeInfo(String dataSource, String accessControlType) {
    this.dataSource = dataSource;
    this.accessControlType = accessControlType;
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
  public String getAccessControlType() {
    return accessControlType;
  }

  public void setAccessControlType(String accessControlType) {
    this.accessControlType = accessControlType;
  }

  @Override
  public String toString() {
    return "DataSourceTypeInfo{dataSource='" + dataSource + "', accessControlType='" + accessControlType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceTypeInfo that = (DataSourceTypeInfo) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(accessControlType, that.accessControlType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, accessControlType);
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
    private String accessControlType;

    public DataSourceTypeInfo build() {
      DataSourceTypeInfo result = new DataSourceTypeInfo();
      result.dataSource = this.dataSource;
      result.accessControlType = this.accessControlType;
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
    public Builder accessControlType(String accessControlType) {
      this.accessControlType = accessControlType;
      return this;
    }
  }
}
