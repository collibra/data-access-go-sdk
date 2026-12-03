package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object for updating comments.
 */
@Generated
public class CommentUpdateInput {
  /**
   * The ID of the comment to update.
   */
  private String id;

  /**
   * The new message for the comment.
   */
  private String message;

  public CommentUpdateInput() {
  }

  public CommentUpdateInput(String id, String message) {
    this.id = id;
    this.message = message;
  }

  /**
   * The ID of the comment to update.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The new message for the comment.
   */
  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  @Override
  public String toString() {
    return "CommentUpdateInput{id='" + id + "', message='" + message + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CommentUpdateInput that = (CommentUpdateInput) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(message, that.message);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, message);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the comment to update.
     */
    private String id;

    /**
     * The new message for the comment.
     */
    private String message;

    public CommentUpdateInput build() {
      CommentUpdateInput result = new CommentUpdateInput();
      result.id = this.id;
      result.message = this.message;
      return result;
    }

    /**
     * The ID of the comment to update.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The new message for the comment.
     */
    public Builder message(String message) {
      this.message = message;
      return this;
    }
  }
}
