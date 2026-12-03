package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the result object for an action to an access control, which is triggered during the implementation of an access request. It contains both the access control and the access request that triggered the action.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlFromAccessRequest implements AccessControlFromAccessRequestResult {
  /**
   * The access control that was updated or created.
   */
  private AccessControl accessControl;

  /**
   * The access request from which the action was triggered.
   */
  private AccessRequest accessRequest;

  public AccessControlFromAccessRequest() {
  }

  public AccessControlFromAccessRequest(AccessControl accessControl, AccessRequest accessRequest) {
    this.accessControl = accessControl;
    this.accessRequest = accessRequest;
  }

  /**
   * The access control that was updated or created.
   */
  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The access request from which the action was triggered.
   */
  public AccessRequest getAccessRequest() {
    return accessRequest;
  }

  public void setAccessRequest(AccessRequest accessRequest) {
    this.accessRequest = accessRequest;
  }

  @Override
  public String toString() {
    return "AccessControlFromAccessRequest{accessControl='" + accessControl + "', accessRequest='" + accessRequest + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFromAccessRequest that = (AccessControlFromAccessRequest) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(accessRequest, that.accessRequest);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, accessRequest);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The access control that was updated or created.
     */
    private AccessControl accessControl;

    /**
     * The access request from which the action was triggered.
     */
    private AccessRequest accessRequest;

    public AccessControlFromAccessRequest build() {
      AccessControlFromAccessRequest result = new AccessControlFromAccessRequest();
      result.accessControl = this.accessControl;
      result.accessRequest = this.accessRequest;
      return result;
    }

    /**
     * The access control that was updated or created.
     */
    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The access request from which the action was triggered.
     */
    public Builder accessRequest(AccessRequest accessRequest) {
      this.accessRequest = accessRequest;
      return this;
    }
  }
}
