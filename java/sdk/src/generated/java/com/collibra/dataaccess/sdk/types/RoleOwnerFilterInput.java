package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Input object for filtering listing owners.
 */
@Generated
public class RoleOwnerFilterInput {
  /**
   * Also included inherited assignments (from ancestor resources). By default (if not set), this is false.
   */
  private Boolean inherited = false;

  /**
   * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
   */
  private Boolean inheritedOnly = false;

  /**
   * Which source(s) an owner must have been assigned from. By default (if not set), only manually-assigned (deletable) owners are returned.
   */
  private List<OwnerSource> sources = Arrays.asList(OwnerSource.Manual);

  public RoleOwnerFilterInput() {
  }

  public RoleOwnerFilterInput(Boolean inherited, Boolean inheritedOnly, List<OwnerSource> sources) {
    this.inherited = inherited;
    this.inheritedOnly = inheritedOnly;
    this.sources = sources;
  }

  /**
   * Also included inherited assignments (from ancestor resources). By default (if not set), this is false.
   */
  public Boolean getInherited() {
    return inherited;
  }

  public void setInherited(Boolean inherited) {
    this.inherited = inherited;
  }

  /**
   * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
   */
  public Boolean getInheritedOnly() {
    return inheritedOnly;
  }

  public void setInheritedOnly(Boolean inheritedOnly) {
    this.inheritedOnly = inheritedOnly;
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
    return "RoleOwnerFilterInput{inherited='" + inherited + "', inheritedOnly='" + inheritedOnly + "', sources='" + sources + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleOwnerFilterInput that = (RoleOwnerFilterInput) o;
    return Objects.equals(inherited, that.inherited) &&
        Objects.equals(inheritedOnly, that.inheritedOnly) &&
        Objects.equals(sources, that.sources);
  }

  @Override
  public int hashCode() {
    return Objects.hash(inherited, inheritedOnly, sources);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Also included inherited assignments (from ancestor resources). By default (if not set), this is false.
     */
    private Boolean inherited = false;

    /**
     * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
     */
    private Boolean inheritedOnly = false;

    /**
     * Which source(s) an owner must have been assigned from. By default (if not set), only manually-assigned (deletable) owners are returned.
     */
    private List<OwnerSource> sources = Arrays.asList(OwnerSource.Manual);

    public RoleOwnerFilterInput build() {
      RoleOwnerFilterInput result = new RoleOwnerFilterInput();
      result.inherited = this.inherited;
      result.inheritedOnly = this.inheritedOnly;
      result.sources = this.sources;
      return result;
    }

    /**
     * Also included inherited assignments (from ancestor resources). By default (if not set), this is false.
     */
    public Builder inherited(Boolean inherited) {
      this.inherited = inherited;
      return this;
    }

    /**
     * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
     */
    public Builder inheritedOnly(Boolean inheritedOnly) {
      this.inheritedOnly = inheritedOnly;
      return this;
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
