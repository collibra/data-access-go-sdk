package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents the result of an access control update when access requests were created as part of the update.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlWithOptionalAccessRequests implements AccessControlWithOptionalAccessRequestsResult {
  /**
   * The updated access control.
   */
  private AccessControl accessControl;

  /**
   * The list of access requests that was created as part of the update.
   */
  private List<AccessRequest> accessRequests;

  public AccessControlWithOptionalAccessRequests() {
  }

  public AccessControlWithOptionalAccessRequests(AccessControl accessControl,
      List<AccessRequest> accessRequests) {
    this.accessControl = accessControl;
    this.accessRequests = accessRequests;
  }

  /**
   * The updated access control.
   */
  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The list of access requests that was created as part of the update.
   */
  public List<AccessRequest> getAccessRequests() {
    return accessRequests;
  }

  public void setAccessRequests(List<AccessRequest> accessRequests) {
    this.accessRequests = accessRequests;
  }

  @Override
  public String toString() {
    return "AccessControlWithOptionalAccessRequests{accessControl='" + accessControl + "', accessRequests='" + accessRequests + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWithOptionalAccessRequests that = (AccessControlWithOptionalAccessRequests) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(accessRequests, that.accessRequests);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, accessRequests);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The updated access control.
     */
    private AccessControl accessControl;

    /**
     * The list of access requests that was created as part of the update.
     */
    private List<AccessRequest> accessRequests;

    public AccessControlWithOptionalAccessRequests build() {
      AccessControlWithOptionalAccessRequests result = new AccessControlWithOptionalAccessRequests();
      result.accessControl = this.accessControl;
      result.accessRequests = this.accessRequests;
      return result;
    }

    /**
     * The updated access control.
     */
    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The list of access requests that was created as part of the update.
     */
    public Builder accessRequests(List<AccessRequest> accessRequests) {
      this.accessRequests = accessRequests;
      return this;
    }
  }
}
