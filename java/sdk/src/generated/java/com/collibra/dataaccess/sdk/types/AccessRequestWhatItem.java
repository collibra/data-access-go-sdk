package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a WHAT item in the access request.
 */
@Generated
public class AccessRequestWhatItem {
  /**
   * The data object of the WHAT item.
   */
  private AccessRequestDataObjectWhatItem dataObject;

  /**
   * The access control of the WHAT item.
   */
  private AccessControlResult accessControl;

  /**
   * The current output (implementation state) of this WHAT item.
   */
  private AccessRequestOutcome outcome;

  public AccessRequestWhatItem() {
  }

  public AccessRequestWhatItem(AccessRequestDataObjectWhatItem dataObject,
      AccessControlResult accessControl, AccessRequestOutcome outcome) {
    this.dataObject = dataObject;
    this.accessControl = accessControl;
    this.outcome = outcome;
  }

  /**
   * The data object of the WHAT item.
   */
  public AccessRequestDataObjectWhatItem getDataObject() {
    return dataObject;
  }

  public void setDataObject(AccessRequestDataObjectWhatItem dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The access control of the WHAT item.
   */
  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The current output (implementation state) of this WHAT item.
   */
  public AccessRequestOutcome getOutcome() {
    return outcome;
  }

  public void setOutcome(AccessRequestOutcome outcome) {
    this.outcome = outcome;
  }

  @Override
  public String toString() {
    return "AccessRequestWhatItem{dataObject='" + dataObject + "', accessControl='" + accessControl + "', outcome='" + outcome + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestWhatItem that = (AccessRequestWhatItem) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(outcome, that.outcome);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, accessControl, outcome);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data object of the WHAT item.
     */
    private AccessRequestDataObjectWhatItem dataObject;

    /**
     * The access control of the WHAT item.
     */
    private AccessControlResult accessControl;

    /**
     * The current output (implementation state) of this WHAT item.
     */
    private AccessRequestOutcome outcome;

    public AccessRequestWhatItem build() {
      AccessRequestWhatItem result = new AccessRequestWhatItem();
      result.dataObject = this.dataObject;
      result.accessControl = this.accessControl;
      result.outcome = this.outcome;
      return result;
    }

    /**
     * The data object of the WHAT item.
     */
    public Builder dataObject(AccessRequestDataObjectWhatItem dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The access control of the WHAT item.
     */
    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The current output (implementation state) of this WHAT item.
     */
    public Builder outcome(AccessRequestOutcome outcome) {
      this.outcome = outcome;
      return this;
    }
  }
}
