package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AccountConnection]({{Types.AccountConnection}})
 */
@Generated
public class AccountEdge {
  /**
   * The actual account.
   */
  private Account node;

  /**
   * The cursor for this item for pagination.
   */
  private String cursor;

  public AccountEdge() {
  }

  public AccountEdge(Account node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual account.
   */
  public Account getNode() {
    return node;
  }

  public void setNode(Account node) {
    this.node = node;
  }

  /**
   * The cursor for this item for pagination.
   */
  public String getCursor() {
    return cursor;
  }

  public void setCursor(String cursor) {
    this.cursor = cursor;
  }

  @Override
  public String toString() {
    return "AccountEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccountEdge that = (AccountEdge) o;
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
     * The actual account.
     */
    private Account node;

    /**
     * The cursor for this item for pagination.
     */
    private String cursor;

    public AccountEdge build() {
      AccountEdge result = new AccountEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual account.
     */
    public Builder node(Account node) {
      this.node = node;
      return this;
    }

    /**
     * The cursor for this item for pagination.
     */
    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }
  }
}
