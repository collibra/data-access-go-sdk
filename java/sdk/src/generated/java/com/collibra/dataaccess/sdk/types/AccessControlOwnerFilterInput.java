package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Input object for filtering an AccessControl's owners. AccessControl owners are always direct, so unlike [RoleOwnerFilterInput]({{Types.RoleOwnerFilterInput}}) there is no inheritance option.
 */
@Generated
public class AccessControlOwnerFilterInput {
  /**
   * Which source(s) an owner must have been assigned from. By default (if not set), only manually-assigned (deletable) owners are returned.
   */
  private List<OwnerSource> sources = Arrays.asList(OwnerSource.Manual);

  public AccessControlOwnerFilterInput() {
  }

  public AccessControlOwnerFilterInput(List<OwnerSource> sources) {
    this.sources = sources;
  }

  /**
   * Which source(s) an owner must have been assigned from. By default (if not set), only manually-assigned (deletable) owners are returned.
   */
  public List<OwnerSource> getSources() {
    return sources;
  }

  public void setSources(List<OwnerSource> sources) {
    this.sources = sources;
  }

  @Override
  public String toString() {
    return "AccessControlOwnerFilterInput{sources='" + sources + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlOwnerFilterInput that = (AccessControlOwnerFilterInput) o;
    return Objects.equals(sources, that.sources);
  }

  @Override
  public int hashCode() {
    return Objects.hash(sources);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Which source(s) an owner must have been assigned from. By default (if not set), only manually-assigned (deletable) owners are returned.
     */
    private List<OwnerSource> sources = Arrays.asList(OwnerSource.Manual);

    public AccessControlOwnerFilterInput build() {
      AccessControlOwnerFilterInput result = new AccessControlOwnerFilterInput();
      result.sources = this.sources;
      return result;
    }

    /**
     * Which source(s) an owner must have been assigned from. By default (if not set), only manually-assigned (deletable) owners are returned.
     */
    public Builder sources(List<OwnerSource> sources) {
      this.sources = sources;
      return this;
    }
  }
}
