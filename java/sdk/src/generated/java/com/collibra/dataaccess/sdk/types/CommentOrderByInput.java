package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Determines the sorting order for comments.
 */
@Generated
public class CommentOrderByInput {
  private Sort createdAt;

  public CommentOrderByInput() {
  }

  public CommentOrderByInput(Sort createdAt) {
    this.createdAt = createdAt;
  }

  public Sort getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Sort createdAt) {
    this.createdAt = createdAt;
  }

  @Override
  public String toString() {
    return "CommentOrderByInput{createdAt='" + createdAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CommentOrderByInput that = (CommentOrderByInput) o;
    return Objects.equals(createdAt, that.createdAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(createdAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort createdAt;

    public CommentOrderByInput build() {
      CommentOrderByInput result = new CommentOrderByInput();
      result.createdAt = this.createdAt;
      return result;
    }

    public Builder createdAt(Sort createdAt) {
      this.createdAt = createdAt;
      return this;
    }
  }
}
