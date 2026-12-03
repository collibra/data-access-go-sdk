package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input type for a WHAT item of an access request. Either `dataObject` or `accessControl` must be set.
 */
@Generated
public class AccessRequestWhatInput {
  /**
   * The data object that you request access to.
   */
  private AccessRequestDataObjectWhatInput dataObject;

  /**
   * The access control you request access to.
   */
  private AccessRequestAccessControlWhatInput accessControl;

  public AccessRequestWhatInput() {
  }

  public AccessRequestWhatInput(AccessRequestDataObjectWhatInput dataObject,
      AccessRequestAccessControlWhatInput accessControl) {
    this.dataObject = dataObject;
    this.accessControl = accessControl;
  }

  /**
   * The data object that you request access to.
   */
  public AccessRequestDataObjectWhatInput getDataObject() {
    return dataObject;
  }

  public void setDataObject(AccessRequestDataObjectWhatInput dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The access control you request access to.
   */
  public AccessRequestAccessControlWhatInput getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessRequestAccessControlWhatInput accessControl) {
    this.accessControl = accessControl;
  }

  @Override
  public String toString() {
    return "AccessRequestWhatInput{dataObject='" + dataObject + "', accessControl='" + accessControl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestWhatInput that = (AccessRequestWhatInput) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(accessControl, that.accessControl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, accessControl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data object that you request access to.
     */
    private AccessRequestDataObjectWhatInput dataObject;

    /**
     * The access control you request access to.
     */
    private AccessRequestAccessControlWhatInput accessControl;

    public AccessRequestWhatInput build() {
      AccessRequestWhatInput result = new AccessRequestWhatInput();
      result.dataObject = this.dataObject;
      result.accessControl = this.accessControl;
      return result;
    }

    /**
     * The data object that you request access to.
     */
    public Builder dataObject(AccessRequestDataObjectWhatInput dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The access control you request access to.
     */
    public Builder accessControl(AccessRequestAccessControlWhatInput accessControl) {
      this.accessControl = accessControl;
      return this;
    }
  }
}
