package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the sorting options when listing users.
 */
@Generated
public class UserOrderByInput {
  private Sort name;

  private Sort email;

  private Sort lastActive;

  public UserOrderByInput() {
  }

  public UserOrderByInput(Sort name, Sort email, Sort lastActive) {
    this.name = name;
    this.email = email;
    this.lastActive = lastActive;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  public Sort getEmail() {
    return email;
  }

  public void setEmail(Sort email) {
    this.email = email;
  }

  public Sort getLastActive() {
    return lastActive;
  }

  public void setLastActive(Sort lastActive) {
    this.lastActive = lastActive;
  }

  @Override
  public String toString() {
    return "UserOrderByInput{name='" + name + "', email='" + email + "', lastActive='" + lastActive + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserOrderByInput that = (UserOrderByInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(email, that.email) &&
        Objects.equals(lastActive, that.lastActive);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, email, lastActive);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    private Sort email;

    private Sort lastActive;

    public UserOrderByInput build() {
      UserOrderByInput result = new UserOrderByInput();
      result.name = this.name;
      result.email = this.email;
      result.lastActive = this.lastActive;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }

    public Builder email(Sort email) {
      this.email = email;
      return this;
    }

    public Builder lastActive(Sort lastActive) {
      this.lastActive = lastActive;
      return this;
    }
  }
}
