package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class Graph {
  private List<GraphNode> nodes;

  private List<GraphEdge> edges;

  public Graph() {
  }

  public Graph(List<GraphNode> nodes, List<GraphEdge> edges) {
    this.nodes = nodes;
    this.edges = edges;
  }

  public List<GraphNode> getNodes() {
    return nodes;
  }

  public void setNodes(List<GraphNode> nodes) {
    this.nodes = nodes;
  }

  public List<GraphEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<GraphEdge> edges) {
    this.edges = edges;
  }

  @Override
  public String toString() {
    return "Graph{nodes='" + nodes + "', edges='" + edges + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Graph that = (Graph) o;
    return Objects.equals(nodes, that.nodes) &&
        Objects.equals(edges, that.edges);
  }

  @Override
  public int hashCode() {
    return Objects.hash(nodes, edges);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<GraphNode> nodes;

    private List<GraphEdge> edges;

    public Graph build() {
      Graph result = new Graph();
      result.nodes = this.nodes;
      result.edges = this.edges;
      return result;
    }

    public Builder nodes(List<GraphNode> nodes) {
      this.nodes = nodes;
      return this;
    }

    public Builder edges(List<GraphEdge> edges) {
      this.edges = edges;
      return this;
    }
  }
}
