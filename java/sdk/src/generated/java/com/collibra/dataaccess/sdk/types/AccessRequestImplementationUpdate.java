package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The comment type recording options that were implemented (granted) on an access request. The implementer is the comment's author.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessRequestImplementationUpdate implements MessageValue {
  /**
   * The options (WHAT items) that were implemented by this action.
   */
  private List<AccessRequestStepResult> options;

  /**
   * The access control this action was implemented through. For a SCIM-routed implementation this is the controlling group, not the implemented option. Null on comments stored before this field existed.
   */
  private AccessControl implementedThrough;

  public AccessRequestImplementationUpdate() {
  }

  public AccessRequestImplementationUpdate(List<AccessRequestStepResult> options,
      AccessControl implementedThrough) {
    this.options = options;
    this.implementedThrough = implementedThrough;
  }

  /**
   * The options (WHAT items) that were implemented by this action.
   */
  public List<AccessRequestStepResult> getOptions() {
    return options;
  }

  public void setOptions(List<AccessRequestStepResult> options) {
    this.options = options;
  }

  /**
   * The access control this action was implemented through. For a SCIM-routed implementation this is the controlling group, not the implemented option. Null on comments stored before this field existed.
   */
  public AccessControl getImplementedThrough() {
    return implementedThrough;
  }

  public void setImplementedThrough(AccessControl implementedThrough) {
    this.implementedThrough = implementedThrough;
  }

  @Override
  public String toString() {
    return "AccessRequestImplementationUpdate{options='" + options + "', implementedThrough='" + implementedThrough + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestImplementationUpdate that = (AccessRequestImplementationUpdate) o;
    return Objects.equals(options, that.options) &&
        Objects.equals(implementedThrough, that.implementedThrough);
  }

  @Override
  public int hashCode() {
    return Objects.hash(options, implementedThrough);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The options (WHAT items) that were implemented by this action.
     */
    private List<AccessRequestStepResult> options;

    /**
     * The access control this action was implemented through. For a SCIM-routed implementation this is the controlling group, not the implemented option. Null on comments stored before this field existed.
     */
    private AccessControl implementedThrough;

    public AccessRequestImplementationUpdate build() {
      AccessRequestImplementationUpdate result = new AccessRequestImplementationUpdate();
      result.options = this.options;
      result.implementedThrough = this.implementedThrough;
      return result;
    }

    /**
     * The options (WHAT items) that were implemented by this action.
     */
    public Builder options(List<AccessRequestStepResult> options) {
      this.options = options;
      return this;
    }

    /**
     * The access control this action was implemented through. For a SCIM-routed implementation this is the controlling group, not the implemented option. Null on comments stored before this field existed.
     */
    public Builder implementedThrough(AccessControl implementedThrough) {
      this.implementedThrough = implementedThrough;
      return this;
    }
  }
}
