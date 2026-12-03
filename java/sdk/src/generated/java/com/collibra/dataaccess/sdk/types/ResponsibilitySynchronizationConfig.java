package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Per-tenant configuration for synchronizing data object owners from Collibra responsibilities.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class ResponsibilitySynchronizationConfig implements ResponsibilitySynchronizationConfigResult {
  /**
   * The Collibra resource role ids used to synchronize responsibilities. Empty if not yet configured.
   */
  private List<String> resourceRoles;

  public ResponsibilitySynchronizationConfig() {
  }

  public ResponsibilitySynchronizationConfig(List<String> resourceRoles) {
    this.resourceRoles = resourceRoles;
  }

  /**
   * The Collibra resource role ids used to synchronize responsibilities. Empty if not yet configured.
   */
  public List<String> getResourceRoles() {
    return resourceRoles;
  }

  public void setResourceRoles(List<String> resourceRoles) {
    this.resourceRoles = resourceRoles;
  }

  @Override
  public String toString() {
    return "ResponsibilitySynchronizationConfig{resourceRoles='" + resourceRoles + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ResponsibilitySynchronizationConfig that = (ResponsibilitySynchronizationConfig) o;
    return Objects.equals(resourceRoles, that.resourceRoles);
  }

  @Override
  public int hashCode() {
    return Objects.hash(resourceRoles);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The Collibra resource role ids used to synchronize responsibilities. Empty if not yet configured.
     */
    private List<String> resourceRoles;

    public ResponsibilitySynchronizationConfig build() {
      ResponsibilitySynchronizationConfig result = new ResponsibilitySynchronizationConfig();
      result.resourceRoles = this.resourceRoles;
      return result;
    }

    /**
     * The Collibra resource role ids used to synchronize responsibilities. Empty if not yet configured.
     */
    public Builder resourceRoles(List<String> resourceRoles) {
      this.resourceRoles = resourceRoles;
      return this;
    }
  }
}
