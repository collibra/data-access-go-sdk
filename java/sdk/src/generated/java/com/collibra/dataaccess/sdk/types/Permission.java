package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a permission set on a data object.
 */
@Generated
public class Permission {
  /**
   * The permission set on the data object.
   */
  private String name;

  /**
   * The description of that permission.
   */
  private String description;

  public Permission() {
  }

  public Permission(String name, String description) {
    this.name = name;
    this.description = description;
  }

  /**
   * The permission set on the data object.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The description of that permission.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  @Override
  public String toString() {
    return "Permission{name='" + name + "', description='" + description + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Permission that = (Permission) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(description, that.description);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, description);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permission set on the data object.
     */
    private String name;

    /**
     * The description of that permission.
     */
    private String description;

    public Permission build() {
      Permission result = new Permission();
      result.name = this.name;
      result.description = this.description;
      return result;
    }

    /**
     * The permission set on the data object.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The description of that permission.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }
  }
}
