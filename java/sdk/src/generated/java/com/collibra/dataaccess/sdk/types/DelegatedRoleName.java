package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The name of a delegated role in one data source.
 */
@Generated
public class DelegatedRoleName {
  /**
   * The data source the role has this name in.
   */
  private DataSource dataSource;

  /**
   * The actual name the connector reported, or else the DELEGATED_ name the role was created with.
   */
  private String name;

  public DelegatedRoleName() {
  }

  public DelegatedRoleName(DataSource dataSource, String name) {
    this.dataSource = dataSource;
    this.name = name;
  }

  /**
   * The data source the role has this name in.
   */
  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The actual name the connector reported, or else the DELEGATED_ name the role was created with.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  @Override
  public String toString() {
    return "DelegatedRoleName{dataSource='" + dataSource + "', name='" + name + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DelegatedRoleName that = (DelegatedRoleName) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(name, that.name);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, name);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data source the role has this name in.
     */
    private DataSource dataSource;

    /**
     * The actual name the connector reported, or else the DELEGATED_ name the role was created with.
     */
    private String name;

    public DelegatedRoleName build() {
      DelegatedRoleName result = new DelegatedRoleName();
      result.dataSource = this.dataSource;
      result.name = this.name;
      return result;
    }

    /**
     * The data source the role has this name in.
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The actual name the connector reported, or else the DELEGATED_ name the role was created with.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }
  }
}
