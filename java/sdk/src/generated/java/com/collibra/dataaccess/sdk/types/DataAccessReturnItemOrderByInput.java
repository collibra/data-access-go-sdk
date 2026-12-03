package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Specifies the sorting options for sorting the users that have access on a data object.
 */
@Generated
public class DataAccessReturnItemOrderByInput {
  private UserOrderByInput user;

  private AccessControlOrderByInput accessControl;

  public DataAccessReturnItemOrderByInput() {
  }

  public DataAccessReturnItemOrderByInput(UserOrderByInput user,
      AccessControlOrderByInput accessControl) {
    this.user = user;
    this.accessControl = accessControl;
  }

  public UserOrderByInput getUser() {
    return user;
  }

  public void setUser(UserOrderByInput user) {
    this.user = user;
  }

  public AccessControlOrderByInput getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlOrderByInput accessControl) {
    this.accessControl = accessControl;
  }

  @Override
  public String toString() {
    return "DataAccessReturnItemOrderByInput{user='" + user + "', accessControl='" + accessControl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataAccessReturnItemOrderByInput that = (DataAccessReturnItemOrderByInput) o;
    return Objects.equals(user, that.user) &&
        Objects.equals(accessControl, that.accessControl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(user, accessControl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private UserOrderByInput user;

    private AccessControlOrderByInput accessControl;

    public DataAccessReturnItemOrderByInput build() {
      DataAccessReturnItemOrderByInput result = new DataAccessReturnItemOrderByInput();
      result.user = this.user;
      result.accessControl = this.accessControl;
      return result;
    }

    public Builder user(UserOrderByInput user) {
      this.user = user;
      return this;
    }

    public Builder accessControl(AccessControlOrderByInput accessControl) {
      this.accessControl = accessControl;
      return this;
    }
  }
}
