package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to reference a data object by its `fullName`.
 */
@Generated
public class AccessControlWhatDoByNameInput {
  /**
   * The full name of the data object.
   */
  private String fullName;

  /**
   * The data source ID of the data object.
   */
  private String dataSource;

  public AccessControlWhatDoByNameInput() {
  }

  public AccessControlWhatDoByNameInput(String fullName, String dataSource) {
    this.fullName = fullName;
    this.dataSource = dataSource;
  }

  /**
   * The full name of the data object.
   */
  public String getFullName() {
    return fullName;
  }

  public void setFullName(String fullName) {
    this.fullName = fullName;
  }

  /**
   * The data source ID of the data object.
   */
  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  @Override
  public String toString() {
    return "AccessControlWhatDoByNameInput{fullName='" + fullName + "', dataSource='" + dataSource + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhatDoByNameInput that = (AccessControlWhatDoByNameInput) o;
    return Objects.equals(fullName, that.fullName) &&
        Objects.equals(dataSource, that.dataSource);
  }

  @Override
  public int hashCode() {
    return Objects.hash(fullName, dataSource);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The full name of the data object.
     */
    private String fullName;

    /**
     * The data source ID of the data object.
     */
    private String dataSource;

    public AccessControlWhatDoByNameInput build() {
      AccessControlWhatDoByNameInput result = new AccessControlWhatDoByNameInput();
      result.fullName = this.fullName;
      result.dataSource = this.dataSource;
      return result;
    }

    /**
     * The full name of the data object.
     */
    public Builder fullName(String fullName) {
      this.fullName = fullName;
      return this;
    }

    /**
     * The data source ID of the data object.
     */
    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }
  }
}
