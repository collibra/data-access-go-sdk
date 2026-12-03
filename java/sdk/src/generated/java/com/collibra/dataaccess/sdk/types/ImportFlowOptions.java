package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class ImportFlowOptions {
  private List<String> tagSourcesScope;

  public ImportFlowOptions() {
  }

  public ImportFlowOptions(List<String> tagSourcesScope) {
    this.tagSourcesScope = tagSourcesScope;
  }

  public List<String> getTagSourcesScope() {
    return tagSourcesScope;
  }

  public void setTagSourcesScope(List<String> tagSourcesScope) {
    this.tagSourcesScope = tagSourcesScope;
  }

  @Override
  public String toString() {
    return "ImportFlowOptions{tagSourcesScope='" + tagSourcesScope + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ImportFlowOptions that = (ImportFlowOptions) o;
    return Objects.equals(tagSourcesScope, that.tagSourcesScope);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tagSourcesScope);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> tagSourcesScope;

    public ImportFlowOptions build() {
      ImportFlowOptions result = new ImportFlowOptions();
      result.tagSourcesScope = this.tagSourcesScope;
      return result;
    }

    public Builder tagSourcesScope(List<String> tagSourcesScope) {
      this.tagSourcesScope = tagSourcesScope;
      return this;
    }
  }
}
