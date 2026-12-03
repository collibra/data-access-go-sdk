package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class StructuredError {
  private ErrorCategory category;

  private String message;

  private String hint;

  /**
   * The affected object.
   */
  private String resource;

  private List<PermissionCheck> missingPermissions;

  private List<PermissionKeyValue> details;

  public StructuredError() {
  }

  public StructuredError(ErrorCategory category, String message, String hint, String resource,
      List<PermissionCheck> missingPermissions, List<PermissionKeyValue> details) {
    this.category = category;
    this.message = message;
    this.hint = hint;
    this.resource = resource;
    this.missingPermissions = missingPermissions;
    this.details = details;
  }

  public ErrorCategory getCategory() {
    return category;
  }

  public void setCategory(ErrorCategory category) {
    this.category = category;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  public String getHint() {
    return hint;
  }

  public void setHint(String hint) {
    this.hint = hint;
  }

  /**
   * The affected object.
   */
  public String getResource() {
    return resource;
  }

  public void setResource(String resource) {
    this.resource = resource;
  }

  public List<PermissionCheck> getMissingPermissions() {
    return missingPermissions;
  }

  public void setMissingPermissions(List<PermissionCheck> missingPermissions) {
    this.missingPermissions = missingPermissions;
  }

  public List<PermissionKeyValue> getDetails() {
    return details;
  }

  public void setDetails(List<PermissionKeyValue> details) {
    this.details = details;
  }

  @Override
  public String toString() {
    return "StructuredError{category='" + category + "', message='" + message + "', hint='" + hint + "', resource='" + resource + "', missingPermissions='" + missingPermissions + "', details='" + details + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    StructuredError that = (StructuredError) o;
    return Objects.equals(category, that.category) &&
        Objects.equals(message, that.message) &&
        Objects.equals(hint, that.hint) &&
        Objects.equals(resource, that.resource) &&
        Objects.equals(missingPermissions, that.missingPermissions) &&
        Objects.equals(details, that.details);
  }

  @Override
  public int hashCode() {
    return Objects.hash(category, message, hint, resource, missingPermissions, details);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private ErrorCategory category;

    private String message;

    private String hint;

    /**
     * The affected object.
     */
    private String resource;

    private List<PermissionCheck> missingPermissions;

    private List<PermissionKeyValue> details;

    public StructuredError build() {
      StructuredError result = new StructuredError();
      result.category = this.category;
      result.message = this.message;
      result.hint = this.hint;
      result.resource = this.resource;
      result.missingPermissions = this.missingPermissions;
      result.details = this.details;
      return result;
    }

    public Builder category(ErrorCategory category) {
      this.category = category;
      return this;
    }

    public Builder message(String message) {
      this.message = message;
      return this;
    }

    public Builder hint(String hint) {
      this.hint = hint;
      return this;
    }

    /**
     * The affected object.
     */
    public Builder resource(String resource) {
      this.resource = resource;
      return this;
    }

    public Builder missingPermissions(List<PermissionCheck> missingPermissions) {
      this.missingPermissions = missingPermissions;
      return this;
    }

    public Builder details(List<PermissionKeyValue> details) {
      this.details = details;
      return this;
    }
  }
}
