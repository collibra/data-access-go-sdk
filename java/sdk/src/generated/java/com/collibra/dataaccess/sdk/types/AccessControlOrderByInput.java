package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for access control lists.
 */
@Generated
public class AccessControlOrderByInput {
  private Sort name;

  private Sort createdAt;

  private Sort modifiedAt;

  private Sort action;

  private Sort state;

  private Sort sync;

  public AccessControlOrderByInput() {
  }

  public AccessControlOrderByInput(Sort name, Sort createdAt, Sort modifiedAt, Sort action,
      Sort state, Sort sync) {
    this.name = name;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.action = action;
    this.state = state;
    this.sync = sync;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  public Sort getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Sort createdAt) {
    this.createdAt = createdAt;
  }

  public Sort getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Sort modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  public Sort getAction() {
    return action;
  }

  public void setAction(Sort action) {
    this.action = action;
  }

  public Sort getState() {
    return state;
  }

  public void setState(Sort state) {
    this.state = state;
  }

  public Sort getSync() {
    return sync;
  }

  public void setSync(Sort sync) {
    this.sync = sync;
  }

  @Override
  public String toString() {
    return "AccessControlOrderByInput{name='" + name + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', action='" + action + "', state='" + state + "', sync='" + sync + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlOrderByInput that = (AccessControlOrderByInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(action, that.action) &&
        Objects.equals(state, that.state) &&
        Objects.equals(sync, that.sync);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, createdAt, modifiedAt, action, state, sync);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    private Sort createdAt;

    private Sort modifiedAt;

    private Sort action;

    private Sort state;

    private Sort sync;

    public AccessControlOrderByInput build() {
      AccessControlOrderByInput result = new AccessControlOrderByInput();
      result.name = this.name;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.action = this.action;
      result.state = this.state;
      result.sync = this.sync;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }

    public Builder createdAt(Sort createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder modifiedAt(Sort modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    public Builder action(Sort action) {
      this.action = action;
      return this;
    }

    public Builder state(Sort state) {
      this.state = state;
      return this;
    }

    public Builder sync(Sort sync) {
      this.sync = sync;
      return this;
    }
  }
}
