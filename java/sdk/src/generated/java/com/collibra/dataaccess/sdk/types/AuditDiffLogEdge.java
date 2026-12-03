package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AuditDiffLogConnection]({{Types.AuditDiffLogConnection}})
 */
@Generated
public class AuditDiffLogEdge {
  /**
   * The actual audit log item.
   */
  private AuditDiffLog node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AuditDiffLogEdge() {
  }

  public AuditDiffLogEdge(AuditDiffLog node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual audit log item.
   */
  public AuditDiffLog getNode() {
    return node;
  }

  public void setNode(AuditDiffLog node) {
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
    return "AuditDiffLogEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditDiffLogEdge that = (AuditDiffLogEdge) o;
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
     * The actual audit log item.
     */
    private AuditDiffLog node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AuditDiffLogEdge build() {
      AuditDiffLogEdge result = new AuditDiffLogEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual audit log item.
     */
    public Builder node(AuditDiffLog node) {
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
