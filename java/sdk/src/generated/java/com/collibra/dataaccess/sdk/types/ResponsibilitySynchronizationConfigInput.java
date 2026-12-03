package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to set the responsibility synchronization configuration.
 */
@Generated
public class ResponsibilitySynchronizationConfigInput {
  /**
   * The Collibra resource role ids used to synchronize responsibilities. Null or an empty list clears the configuration, removes every synchronized owner and disables any future synchronization.
   */
  private List<String> resourceRoles;

  public ResponsibilitySynchronizationConfigInput() {
  }

  public ResponsibilitySynchronizationConfigInput(List<String> resourceRoles) {
    this.resourceRoles = resourceRoles;
  }

  /**
   * The Collibra resource role ids used to synchronize responsibilities. Null or an empty list clears the configuration, removes every synchronized owner and disables any future synchronization.
   */
  public List<String> getResourceRoles() {
    return resourceRoles;
  }

  public void setResourceRoles(List<String> resourceRoles) {
    this.resourceRoles = resourceRoles;
  }

  @Override
  public String toString() {
    return "ResponsibilitySynchronizationConfigInput{resourceRoles='" + resourceRoles + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ResponsibilitySynchronizationConfigInput that = (ResponsibilitySynchronizationConfigInput) o;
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
     * The Collibra resource role ids used to synchronize responsibilities. Null or an empty list clears the configuration, removes every synchronized owner and disables any future synchronization.
     */
    private List<String> resourceRoles;

    public ResponsibilitySynchronizationConfigInput build() {
      ResponsibilitySynchronizationConfigInput result = new ResponsibilitySynchronizationConfigInput();
      result.resourceRoles = this.resourceRoles;
      return result;
    }

    /**
     * The Collibra resource role ids used to synchronize responsibilities. Null or an empty list clears the configuration, removes every synchronized owner and disables any future synchronization.
     */
    public Builder resourceRoles(List<String> resourceRoles) {
      this.resourceRoles = resourceRoles;
      return this;
    }
  }
}
