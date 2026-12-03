package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Orders the list of tag synchronization rules.
 */
@Generated
public class TagSynchronizationRuleOrderByInput {
  /**
   * Order by tag key, ignoring case.
   */
  private Sort tagKey;

  public TagSynchronizationRuleOrderByInput() {
  }

  public TagSynchronizationRuleOrderByInput(Sort tagKey) {
    this.tagKey = tagKey;
  }

  /**
   * Order by tag key, ignoring case.
   */
  public Sort getTagKey() {
    return tagKey;
  }

  public void setTagKey(Sort tagKey) {
    this.tagKey = tagKey;
  }

  @Override
  public String toString() {
    return "TagSynchronizationRuleOrderByInput{tagKey='" + tagKey + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagSynchronizationRuleOrderByInput that = (TagSynchronizationRuleOrderByInput) o;
    return Objects.equals(tagKey, that.tagKey);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tagKey);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Order by tag key, ignoring case.
     */
    private Sort tagKey;

    public TagSynchronizationRuleOrderByInput build() {
      TagSynchronizationRuleOrderByInput result = new TagSynchronizationRuleOrderByInput();
      result.tagKey = this.tagKey;
      return result;
    }

    /**
     * Order by tag key, ignoring case.
     */
    public Builder tagKey(Sort tagKey) {
      this.tagKey = tagKey;
      return this;
    }
  }
}
