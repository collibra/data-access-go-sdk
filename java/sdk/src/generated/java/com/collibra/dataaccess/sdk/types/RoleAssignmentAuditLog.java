package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a change to a role assignment in the audit log.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class RoleAssignmentAuditLog implements AuditDiffItem {
  private String roleId;

  private RoleResult role;

  private String toId;

  private RoleAssignmentAuditToType toType;

  private AuditRoleAssignmentTo to;

  private AuditRoleAssignmentToLastRevision toLastRevision;

  private String onId;

  private RoleAssignmentAuditOnType onType;

  private RoleAssignmentOn on;

  private AuditRoleAssignmentOnLastRevision onLastRevision;

  public RoleAssignmentAuditLog() {
  }

  public RoleAssignmentAuditLog(String roleId, RoleResult role, String toId,
      RoleAssignmentAuditToType toType, AuditRoleAssignmentTo to,
      AuditRoleAssignmentToLastRevision toLastRevision, String onId,
      RoleAssignmentAuditOnType onType, RoleAssignmentOn on,
      AuditRoleAssignmentOnLastRevision onLastRevision) {
    this.roleId = roleId;
    this.role = role;
    this.toId = toId;
    this.toType = toType;
    this.to = to;
    this.toLastRevision = toLastRevision;
    this.onId = onId;
    this.onType = onType;
    this.on = on;
    this.onLastRevision = onLastRevision;
  }

  public String getRoleId() {
    return roleId;
  }

  public void setRoleId(String roleId) {
    this.roleId = roleId;
  }

  public RoleResult getRole() {
    return role;
  }

  public void setRole(RoleResult role) {
    this.role = role;
  }

  public String getToId() {
    return toId;
  }

  public void setToId(String toId) {
    this.toId = toId;
  }

  public RoleAssignmentAuditToType getToType() {
    return toType;
  }

  public void setToType(RoleAssignmentAuditToType toType) {
    this.toType = toType;
  }

  public AuditRoleAssignmentTo getTo() {
    return to;
  }

  public void setTo(AuditRoleAssignmentTo to) {
    this.to = to;
  }

  public AuditRoleAssignmentToLastRevision getToLastRevision() {
    return toLastRevision;
  }

  public void setToLastRevision(AuditRoleAssignmentToLastRevision toLastRevision) {
    this.toLastRevision = toLastRevision;
  }

  public String getOnId() {
    return onId;
  }

  public void setOnId(String onId) {
    this.onId = onId;
  }

  public RoleAssignmentAuditOnType getOnType() {
    return onType;
  }

  public void setOnType(RoleAssignmentAuditOnType onType) {
    this.onType = onType;
  }

  public RoleAssignmentOn getOn() {
    return on;
  }

  public void setOn(RoleAssignmentOn on) {
    this.on = on;
  }

  public AuditRoleAssignmentOnLastRevision getOnLastRevision() {
    return onLastRevision;
  }

  public void setOnLastRevision(AuditRoleAssignmentOnLastRevision onLastRevision) {
    this.onLastRevision = onLastRevision;
  }

  @Override
  public String toString() {
    return "RoleAssignmentAuditLog{roleId='" + roleId + "', role='" + role + "', toId='" + toId + "', toType='" + toType + "', to='" + to + "', toLastRevision='" + toLastRevision + "', onId='" + onId + "', onType='" + onType + "', on='" + on + "', onLastRevision='" + onLastRevision + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssignmentAuditLog that = (RoleAssignmentAuditLog) o;
    return Objects.equals(roleId, that.roleId) &&
        Objects.equals(role, that.role) &&
        Objects.equals(toId, that.toId) &&
        Objects.equals(toType, that.toType) &&
        Objects.equals(to, that.to) &&
        Objects.equals(toLastRevision, that.toLastRevision) &&
        Objects.equals(onId, that.onId) &&
        Objects.equals(onType, that.onType) &&
        Objects.equals(on, that.on) &&
        Objects.equals(onLastRevision, that.onLastRevision);
  }

  @Override
  public int hashCode() {
    return Objects.hash(roleId, role, toId, toType, to, toLastRevision, onId, onType, on, onLastRevision);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String roleId;

    private RoleResult role;

    private String toId;

    private RoleAssignmentAuditToType toType;

    private AuditRoleAssignmentTo to;

    private AuditRoleAssignmentToLastRevision toLastRevision;

    private String onId;

    private RoleAssignmentAuditOnType onType;

    private RoleAssignmentOn on;

    private AuditRoleAssignmentOnLastRevision onLastRevision;

    public RoleAssignmentAuditLog build() {
      RoleAssignmentAuditLog result = new RoleAssignmentAuditLog();
      result.roleId = this.roleId;
      result.role = this.role;
      result.toId = this.toId;
      result.toType = this.toType;
      result.to = this.to;
      result.toLastRevision = this.toLastRevision;
      result.onId = this.onId;
      result.onType = this.onType;
      result.on = this.on;
      result.onLastRevision = this.onLastRevision;
      return result;
    }

    public Builder roleId(String roleId) {
      this.roleId = roleId;
      return this;
    }

    public Builder role(RoleResult role) {
      this.role = role;
      return this;
    }

    public Builder toId(String toId) {
      this.toId = toId;
      return this;
    }

    public Builder toType(RoleAssignmentAuditToType toType) {
      this.toType = toType;
      return this;
    }

    public Builder to(AuditRoleAssignmentTo to) {
      this.to = to;
      return this;
    }

    public Builder toLastRevision(AuditRoleAssignmentToLastRevision toLastRevision) {
      this.toLastRevision = toLastRevision;
      return this;
    }

    public Builder onId(String onId) {
      this.onId = onId;
      return this;
    }

    public Builder onType(RoleAssignmentAuditOnType onType) {
      this.onType = onType;
      return this;
    }

    public Builder on(RoleAssignmentOn on) {
      this.on = on;
      return this;
    }

    public Builder onLastRevision(AuditRoleAssignmentOnLastRevision onLastRevision) {
      this.onLastRevision = onLastRevision;
      return this;
    }
  }
}
