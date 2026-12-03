package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * A tag synchronization rule that sources tags from Collibra's classification mechanism. The tag value is derived directly from the classification.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataClassificationTagSynchronizationRule implements TagSynchronizationRule, TagSynchronizationRuleResult {
  /**
   * Stable identifier for the rule.
   */
  private String id;

  /**
   * Whether this individual rule is active.
   */
  private boolean enabled;

  /**
   * The key under which tags produced by this rule are stored.
   */
  private String tagKey;

  public DataClassificationTagSynchronizationRule() {
  }

  public DataClassificationTagSynchronizationRule(String id, boolean enabled, String tagKey) {
    this.id = id;
    this.enabled = enabled;
    this.tagKey = tagKey;
  }

  /**
   * Stable identifier for the rule.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Whether this individual rule is active.
   */
  public boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  /**
   * The key under which tags produced by this rule are stored.
   */
  public String getTagKey() {
    return tagKey;
  }

  public void setTagKey(String tagKey) {
    this.tagKey = tagKey;
  }

  @Override
  public String toString() {
    return "DataClassificationTagSynchronizationRule{id='" + id + "', enabled='" + enabled + "', tagKey='" + tagKey + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataClassificationTagSynchronizationRule that = (DataClassificationTagSynchronizationRule) o;
    return Objects.equals(id, that.id) &&
        enabled == that.enabled &&
        Objects.equals(tagKey, that.tagKey);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, enabled, tagKey);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Stable identifier for the rule.
     */
    private String id;

    /**
     * Whether this individual rule is active.
     */
    private boolean enabled;

    /**
     * The key under which tags produced by this rule are stored.
     */
    private String tagKey;

    public DataClassificationTagSynchronizationRule build() {
      DataClassificationTagSynchronizationRule result = new DataClassificationTagSynchronizationRule();
      result.id = this.id;
      result.enabled = this.enabled;
      result.tagKey = this.tagKey;
      return result;
    }

    /**
     * Stable identifier for the rule.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Whether this individual rule is active.
     */
    public Builder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    /**
     * The key under which tags produced by this rule are stored.
     */
    public Builder tagKey(String tagKey) {
      this.tagKey = tagKey;
      return this;
    }
  }
}
