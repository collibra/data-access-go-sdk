package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class UserRevision implements AccessControlWhoLastRevisionItem, AuditRoleAssignmentToLastRevision {
  private String id;

  private String name;

  private String email;

  private String collibraUid;

  private Boolean suspended;

  public UserRevision() {
  }

  public UserRevision(String id, String name, String email, String collibraUid, Boolean suspended) {
    this.id = id;
    this.name = name;
    this.email = email;
    this.collibraUid = collibraUid;
    this.suspended = suspended;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  public String getCollibraUid() {
    return collibraUid;
  }

  public void setCollibraUid(String collibraUid) {
    this.collibraUid = collibraUid;
  }

  public Boolean getSuspended() {
    return suspended;
  }

  public void setSuspended(Boolean suspended) {
    this.suspended = suspended;
  }

  @Override
  public String toString() {
    return "UserRevision{id='" + id + "', name='" + name + "', email='" + email + "', collibraUid='" + collibraUid + "', suspended='" + suspended + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserRevision that = (UserRevision) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(email, that.email) &&
        Objects.equals(collibraUid, that.collibraUid) &&
        Objects.equals(suspended, that.suspended);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, email, collibraUid, suspended);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private String name;

    private String email;

    private String collibraUid;

    private Boolean suspended;

    public UserRevision build() {
      UserRevision result = new UserRevision();
      result.id = this.id;
      result.name = this.name;
      result.email = this.email;
      result.collibraUid = this.collibraUid;
      result.suspended = this.suspended;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder email(String email) {
      this.email = email;
      return this;
    }

    public Builder collibraUid(String collibraUid) {
      this.collibraUid = collibraUid;
      return this;
    }

    public Builder suspended(Boolean suspended) {
      this.suspended = suspended;
      return this;
    }
  }
}
