package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for the closeAccessRequest mutation.
 */
@Generated
public class CloseAccessRequestInput {
  /**
   * The ID of the access request to close.
   */
  private String id;

  /**
   * Optional comment to attach when closing.
   */
  private String comment;

  /**
   * Required when the AR closes as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
   */
  private AccessRequestPartialAction partialImplementationAction;

  public CloseAccessRequestInput() {
  }

  public CloseAccessRequestInput(String id, String comment,
      AccessRequestPartialAction partialImplementationAction) {
    this.id = id;
    this.comment = comment;
    this.partialImplementationAction = partialImplementationAction;
  }

  /**
   * The ID of the access request to close.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Optional comment to attach when closing.
   */
  public String getComment() {
    return comment;
  }

  public void setComment(String comment) {
    this.comment = comment;
  }

  /**
   * Required when the AR closes as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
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
    return "CloseAccessRequestInput{id='" + id + "', comment='" + comment + "', partialImplementationAction='" + partialImplementationAction + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CloseAccessRequestInput that = (CloseAccessRequestInput) o;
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
     * The ID of the access request to close.
     */
    private String id;

    /**
     * Optional comment to attach when closing.
     */
    private String comment;

    /**
     * Required when the AR closes as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
     */
    private AccessRequestPartialAction partialImplementationAction;

    public CloseAccessRequestInput build() {
      CloseAccessRequestInput result = new CloseAccessRequestInput();
      result.id = this.id;
      result.comment = this.comment;
      result.partialImplementationAction = this.partialImplementationAction;
      return result;
    }

    /**
     * The ID of the access request to close.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Optional comment to attach when closing.
     */
    public Builder comment(String comment) {
      this.comment = comment;
      return this;
    }

    /**
     * Required when the AR closes as PartiallyImplemented and a GrantVariation exists; ignored otherwise.
     */
    public Builder partialImplementationAction(
        AccessRequestPartialAction partialImplementationAction) {
      this.partialImplementationAction = partialImplementationAction;
      return this;
    }
  }
}
