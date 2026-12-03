package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input type for a WHAT item for an access request, in case it is a access control.
 */
@Generated
public class AccessRequestAccessControlWhatInput {
  /**
   * The ID of the access control.
   */
  private String id;

  public AccessRequestAccessControlWhatInput() {
  }

  public AccessRequestAccessControlWhatInput(String id) {
    this.id = id;
  }

  /**
   * The ID of the access control.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  @Override
  public String toString() {
    return "AccessRequestAccessControlWhatInput{id='" + id + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestAccessControlWhatInput that = (AccessRequestAccessControlWhatInput) o;
    return Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access control.
     */
    private String id;

    public AccessRequestAccessControlWhatInput build() {
      AccessRequestAccessControlWhatInput result = new AccessRequestAccessControlWhatInput();
      result.id = this.id;
      return result;
    }

    /**
     * The ID of the access control.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }
  }
}
