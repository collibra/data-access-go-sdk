package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [UserConnection]({{Types.UserConnection}})
 */
@Generated
public class UserEdge {
  /**
   * The actual user object.
   */
  private User node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public UserEdge() {
  }

  public UserEdge(User node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual user object.
   */
  public User getNode() {
    return node;
  }

  public void setNode(User node) {
    this.node = node;
  }

  /**
   * The cursor of this item for pagination.
   */
  public String getCursor() {
    return cursor;
  }

  public void setCursor(String cursor) {
    this.cursor = cursor;
  }

  @Override
  public String toString() {
    return "UserEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserEdge that = (UserEdge) o;
    return Objects.equals(node, that.node) &&
        Objects.equals(cursor, that.cursor);
  }

  @Override
  public int hashCode() {
    return Objects.hash(node, cursor);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The actual user object.
     */
    private User node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public UserEdge build() {
      UserEdge result = new UserEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual user object.
     */
    public Builder node(User node) {
      this.node = node;
      return this;
    }

    /**
     * The cursor of this item for pagination.
     */
    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }
  }
}
