package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class PageInfo {
  private String startCursor;

  private Boolean hasNextPage;

  public PageInfo() {
  }

  public PageInfo(String startCursor, Boolean hasNextPage) {
    this.startCursor = startCursor;
    this.hasNextPage = hasNextPage;
  }

  public String getStartCursor() {
    return startCursor;
  }

  public void setStartCursor(String startCursor) {
    this.startCursor = startCursor;
  }

  public Boolean getHasNextPage() {
    return hasNextPage;
  }

  public void setHasNextPage(Boolean hasNextPage) {
    this.hasNextPage = hasNextPage;
  }

  @Override
  public String toString() {
    return "PageInfo{startCursor='" + startCursor + "', hasNextPage='" + hasNextPage + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PageInfo that = (PageInfo) o;
    return Objects.equals(startCursor, that.startCursor) &&
        Objects.equals(hasNextPage, that.hasNextPage);
  }

  @Override
  public int hashCode() {
    return Objects.hash(startCursor, hasNextPage);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String startCursor;

    private Boolean hasNextPage;

    public PageInfo build() {
      PageInfo result = new PageInfo();
      result.startCursor = this.startCursor;
      result.hasNextPage = this.hasNextPage;
      return result;
    }

    public Builder startCursor(String startCursor) {
      this.startCursor = startCursor;
      return this;
    }

    public Builder hasNextPage(Boolean hasNextPage) {
      this.hasNextPage = hasNextPage;
      return this;
    }
  }
}
