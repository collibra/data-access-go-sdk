package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for setAccessControlForceFullExport.
 */
@Generated
public class AccessControlForceFullExportInput {
  private String id;

  /**
   * Whether the next export carries the full who list; false removes an earlier request.
   */
  private boolean force;

  public AccessControlForceFullExportInput() {
  }

  public AccessControlForceFullExportInput(String id, boolean force) {
    this.id = id;
    this.force = force;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Whether the next export carries the full who list; false removes an earlier request.
   */
  public boolean getForce() {
    return force;
  }

  public void setForce(boolean force) {
    this.force = force;
  }

  @Override
  public String toString() {
    return "AccessControlForceFullExportInput{id='" + id + "', force='" + force + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlForceFullExportInput that = (AccessControlForceFullExportInput) o;
    return Objects.equals(id, that.id) &&
        force == that.force;
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, force);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    /**
     * Whether the next export carries the full who list; false removes an earlier request.
     */
    private boolean force;

    public AccessControlForceFullExportInput build() {
      AccessControlForceFullExportInput result = new AccessControlForceFullExportInput();
      result.id = this.id;
      result.force = this.force;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Whether the next export carries the full who list; false removes an earlier request.
     */
    public Builder force(boolean force) {
      this.force = force;
      return this;
    }
  }
}
