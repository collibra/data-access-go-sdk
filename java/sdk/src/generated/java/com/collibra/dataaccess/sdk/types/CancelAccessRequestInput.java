package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for the cancelAccessRequest mutation.
 */
@Generated
public class CancelAccessRequestInput {
  /**
   * The ID of the access request to cancel.
   */
  private String id;

  /**
   * Optional comment to attach when cancelling.
   */
  private String comment;

  /**
   * Required when the AR resolves as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
   */
  private AccessRequestPartialAction partialImplementationAction;

  public CancelAccessRequestInput() {
  }

  public CancelAccessRequestInput(String id, String comment,
      AccessRequestPartialAction partialImplementationAction) {
    this.id = id;
    this.comment = comment;
    this.partialImplementationAction = partialImplementationAction;
  }

  /**
   * The ID of the access request to cancel.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Optional comment to attach when cancelling.
   */
  public String getComment() {
    return comment;
  }

  public void setComment(String comment) {
    this.comment = comment;
  }

  /**
   * Required when the AR resolves as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
   */
  public AccessRequestPartialAction getPartialImplementationAction() {
    return partialImplementationAction;
  }

  public void setPartialImplementationAction(
      AccessRequestPartialAction partialImplementationAction) {
    this.partialImplementationAction = partialImplementationAction;
  }

  @Override
  public String toString() {
    return "CancelAccessRequestInput{id='" + id + "', comment='" + comment + "', partialImplementationAction='" + partialImplementationAction + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CancelAccessRequestInput that = (CancelAccessRequestInput) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(comment, that.comment) &&
        Objects.equals(partialImplementationAction, that.partialImplementationAction);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, comment, partialImplementationAction);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access request to cancel.
     */
    private String id;

    /**
     * Optional comment to attach when cancelling.
     */
    private String comment;

    /**
     * Required when the AR resolves as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
     */
    private AccessRequestPartialAction partialImplementationAction;

    public CancelAccessRequestInput build() {
      CancelAccessRequestInput result = new CancelAccessRequestInput();
      result.id = this.id;
      result.comment = this.comment;
      result.partialImplementationAction = this.partialImplementationAction;
      return result;
    }

    /**
     * The ID of the access request to cancel.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Optional comment to attach when cancelling.
     */
    public Builder comment(String comment) {
      this.comment = comment;
      return this;
    }

    /**
     * Required when the AR resolves as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
     */
    public Builder partialImplementationAction(
        AccessRequestPartialAction partialImplementationAction) {
      this.partialImplementationAction = partialImplementationAction;
      return this;
    }
  }
}
