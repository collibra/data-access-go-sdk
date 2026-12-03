package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents a role.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Role implements RoleResult {
  private String id;

  private Instant createdAt;

  private Instant modifiedAt;

  private String name;

  private String description;

  private List<ApplicationPermission> permissions;

  public Role() {
  }

  public Role(String id, Instant createdAt, Instant modifiedAt, String name, String description,
      List<ApplicationPermission> permissions) {
    this.id = id;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.name = name;
    this.description = description;
    this.permissions = permissions;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public List<ApplicationPermission> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<ApplicationPermission> permissions) {
    this.permissions = permissions;
  }

  @Override
  public String toString() {
    return "Role{id='" + id + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', name='" + name + "', description='" + description + "', permissions='" + permissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Role that = (Role) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(permissions, that.permissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, createdAt, modifiedAt, name, description, permissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private Instant createdAt;

    private Instant modifiedAt;

    private String name;

    private String description;

    private List<ApplicationPermission> permissions;

    public Role build() {
      Role result = new Role();
      result.id = this.id;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.name = this.name;
      result.description = this.description;
      result.permissions = this.permissions;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder permissions(List<ApplicationPermission> permissions) {
      this.permissions = permissions;
      return this;
    }
  }
}
