package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to specify the type of the access control in the data source for a grant category.
 */
@Generated
public class GrantCategoryTypeForDataSourceInput {
  /**
   * The data source this type applies to.
   */
  private String dataSource;

  /**
   * The access control type that will be used for this data source.
   */
  private String type;

  public GrantCategoryTypeForDataSourceInput() {
  }

  public GrantCategoryTypeForDataSourceInput(String dataSource, String type) {
    this.dataSource = dataSource;
    this.type = type;
  }

  /**
   * The data source this type applies to.
   */
  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The access control type that will be used for this data source.
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "GrantCategoryTypeForDataSourceInput{dataSource='" + dataSource + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GrantCategoryTypeForDataSourceInput that = (GrantCategoryTypeForDataSourceInput) o;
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
     * The data source this type applies to.
     */
    private String dataSource;

    /**
     * The access control type that will be used for this data source.
     */
    private String type;

    public GrantCategoryTypeForDataSourceInput build() {
      GrantCategoryTypeForDataSourceInput result = new GrantCategoryTypeForDataSourceInput();
      result.dataSource = this.dataSource;
      result.type = this.type;
      return result;
    }

    /**
     * The data source this type applies to.
     */
    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The access control type that will be used for this data source.
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }
  }
}
