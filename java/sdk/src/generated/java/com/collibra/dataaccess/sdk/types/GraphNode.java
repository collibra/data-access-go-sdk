package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class GraphNode {
  private String id;

  private GraphItem node;

  public GraphNode() {
  }

  public GraphNode(String id, GraphItem node) {
    this.id = id;
    this.node = node;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public GraphItem getNode() {
    return node;
  }

  public void setNode(GraphItem node) {
    this.node = node;
  }

  @Override
  public String toString() {
    return "GraphNode{id='" + id + "', node='" + node + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GraphNode that = (GraphNode) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(node, that.node);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, node);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private GraphItem node;

    public GraphNode build() {
      GraphNode result = new GraphNode();
      result.id = this.id;
      result.node = this.node;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder node(GraphItem node) {
      this.node = node;
      return this;
    }
  }
}
