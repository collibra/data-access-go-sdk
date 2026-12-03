package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * One concrete permission the agent verified against the target system.
 */
@Generated
public class PermissionCheck {
  private String displayName;

  private PermissionStatus status;

  private String privilege;

  private String resource;

  private String principal;

  /**
   * Remediation text, e.g. the exact GRANT statement to run.
   */
  private String hint;

  private List<PermissionKeyValue> details;

  public PermissionCheck() {
  }

  public PermissionCheck(String displayName, PermissionStatus status, String privilege,
      String resource, String principal, String hint, List<PermissionKeyValue> details) {
    this.displayName = displayName;
    this.status = status;
    this.privilege = privilege;
    this.resource = resource;
    this.principal = principal;
    this.hint = hint;
    this.details = details;
  }

  public String getDisplayName() {
    return displayName;
  }

  public void setDisplayName(String displayName) {
    this.displayName = displayName;
  }

  public PermissionStatus getStatus() {
    return status;
  }

  public void setStatus(PermissionStatus status) {
    this.status = status;
  }

  public String getPrivilege() {
    return privilege;
  }

  public void setPrivilege(String privilege) {
    this.privilege = privilege;
  }

  public String getResource() {
    return resource;
  }

  public void setResource(String resource) {
    this.resource = resource;
  }

  public String getPrincipal() {
    return principal;
  }

  public void setPrincipal(String principal) {
    this.principal = principal;
  }

  /**
   * Remediation text, e.g. the exact GRANT statement to run.
   */
  public String getHint() {
    return hint;
  }

  public void setHint(String hint) {
    this.hint = hint;
  }

  public List<PermissionKeyValue> getDetails() {
    return details;
  }

  public void setDetails(List<PermissionKeyValue> details) {
    this.details = details;
  }

  @Override
  public String toString() {
    return "PermissionCheck{displayName='" + displayName + "', status='" + status + "', privilege='" + privilege + "', resource='" + resource + "', principal='" + principal + "', hint='" + hint + "', details='" + details + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PermissionCheck that = (PermissionCheck) o;
    return Objects.equals(displayName, that.displayName) &&
        Objects.equals(status, that.status) &&
        Objects.equals(privilege, that.privilege) &&
        Objects.equals(resource, that.resource) &&
        Objects.equals(principal, that.principal) &&
        Objects.equals(hint, that.hint) &&
        Objects.equals(details, that.details);
  }

  @Override
  public int hashCode() {
    return Objects.hash(displayName, status, privilege, resource, principal, hint, details);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String displayName;

    private PermissionStatus status;

    private String privilege;

    private String resource;

    private String principal;

    /**
     * Remediation text, e.g. the exact GRANT statement to run.
     */
    private String hint;

    private List<PermissionKeyValue> details;

    public PermissionCheck build() {
      PermissionCheck result = new PermissionCheck();
      result.displayName = this.displayName;
      result.status = this.status;
      result.privilege = this.privilege;
      result.resource = this.resource;
      result.principal = this.principal;
      result.hint = this.hint;
      result.details = this.details;
      return result;
    }

    public Builder displayName(String displayName) {
      this.displayName = displayName;
      return this;
    }

    public Builder status(PermissionStatus status) {
      this.status = status;
      return this;
    }

    public Builder privilege(String privilege) {
      this.privilege = privilege;
      return this;
    }

    public Builder resource(String resource) {
      this.resource = resource;
      return this;
    }

    public Builder principal(String principal) {
      this.principal = principal;
      return this;
    }

    /**
     * Remediation text, e.g. the exact GRANT statement to run.
     */
    public Builder hint(String hint) {
      this.hint = hint;
      return this;
    }

    public Builder details(List<PermissionKeyValue> details) {
      this.details = details;
      return this;
    }
  }
}
