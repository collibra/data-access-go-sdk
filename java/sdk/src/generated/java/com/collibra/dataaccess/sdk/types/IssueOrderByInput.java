package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Sorting options for listing issues.
 */
@Generated
public class IssueOrderByInput {
  private Sort createdAt;

  private Sort message;

  private Sort issueLevel;

  private Sort issueType;

  public IssueOrderByInput() {
  }

  public IssueOrderByInput(Sort createdAt, Sort message, Sort issueLevel, Sort issueType) {
    this.createdAt = createdAt;
    this.message = message;
    this.issueLevel = issueLevel;
    this.issueType = issueType;
  }

  public Sort getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Sort createdAt) {
    this.createdAt = createdAt;
  }

  public Sort getMessage() {
    return message;
  }

  public void setMessage(Sort message) {
    this.message = message;
  }

  public Sort getIssueLevel() {
    return issueLevel;
  }

  public void setIssueLevel(Sort issueLevel) {
    this.issueLevel = issueLevel;
  }

  public Sort getIssueType() {
    return issueType;
  }

  public void setIssueType(Sort issueType) {
    this.issueType = issueType;
  }

  @Override
  public String toString() {
    return "IssueOrderByInput{createdAt='" + createdAt + "', message='" + message + "', issueLevel='" + issueLevel + "', issueType='" + issueType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    IssueOrderByInput that = (IssueOrderByInput) o;
    return Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(message, that.message) &&
        Objects.equals(issueLevel, that.issueLevel) &&
        Objects.equals(issueType, that.issueType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(createdAt, message, issueLevel, issueType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort createdAt;

    private Sort message;

    private Sort issueLevel;

    private Sort issueType;

    public IssueOrderByInput build() {
      IssueOrderByInput result = new IssueOrderByInput();
      result.createdAt = this.createdAt;
      result.message = this.message;
      result.issueLevel = this.issueLevel;
      result.issueType = this.issueType;
      return result;
    }

    public Builder createdAt(Sort createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder message(Sort message) {
      this.message = message;
      return this;
    }

    public Builder issueLevel(Sort issueLevel) {
      this.issueLevel = issueLevel;
      return this;
    }

    public Builder issueType(Sort issueType) {
      this.issueType = issueType;
      return this;
    }
  }
}
