package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents the change to the WHAT ABAC rules of an access control.
 */
@Generated
public class ModifiedWhatAbacRules {
  /**
   * The old WHAT ABAC rules.
   */
  private List<WhatAbacRule> oldValue;

  /**
   * The new WHAT ABAC rules.
   */
  private List<WhatAbacRule> newValue;

  /**
   * The old WHAT ABAC rules at this point in time.
   */
  private List<AuditWhatAbacRule> oldRules;

  /**
   * The new WHAT ABAC rules at this point in time.
   */
  private List<AuditWhatAbacRule> newRules;

  public ModifiedWhatAbacRules() {
  }

  public ModifiedWhatAbacRules(List<WhatAbacRule> oldValue, List<WhatAbacRule> newValue,
      List<AuditWhatAbacRule> oldRules, List<AuditWhatAbacRule> newRules) {
    this.oldValue = oldValue;
    this.newValue = newValue;
    this.oldRules = oldRules;
    this.newRules = newRules;
  }

  /**
   * The old WHAT ABAC rules.
   */
  public List<WhatAbacRule> getOldValue() {
    return oldValue;
  }

  public void setOldValue(List<WhatAbacRule> oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new WHAT ABAC rules.
   */
  public List<WhatAbacRule> getNewValue() {
    return newValue;
  }

  public void setNewValue(List<WhatAbacRule> newValue) {
    this.newValue = newValue;
  }

  /**
   * The old WHAT ABAC rules at this point in time.
   */
  public List<AuditWhatAbacRule> getOldRules() {
    return oldRules;
  }

  public void setOldRules(List<AuditWhatAbacRule> oldRules) {
    this.oldRules = oldRules;
  }

  /**
   * The new WHAT ABAC rules at this point in time.
   */
  public List<AuditWhatAbacRule> getNewRules() {
    return newRules;
  }

  public void setNewRules(List<AuditWhatAbacRule> newRules) {
    this.newRules = newRules;
  }

  @Override
  public String toString() {
    return "ModifiedWhatAbacRules{oldValue='" + oldValue + "', newValue='" + newValue + "', oldRules='" + oldRules + "', newRules='" + newRules + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedWhatAbacRules that = (ModifiedWhatAbacRules) o;
    return Objects.equals(oldValue, that.oldValue) &&
        Objects.equals(newValue, that.newValue) &&
        Objects.equals(oldRules, that.oldRules) &&
        Objects.equals(newRules, that.newRules);
  }

  @Override
  public int hashCode() {
    return Objects.hash(oldValue, newValue, oldRules, newRules);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The old WHAT ABAC rules.
     */
    private List<WhatAbacRule> oldValue;

    /**
     * The new WHAT ABAC rules.
     */
    private List<WhatAbacRule> newValue;

    /**
     * The old WHAT ABAC rules at this point in time.
     */
    private List<AuditWhatAbacRule> oldRules;

    /**
     * The new WHAT ABAC rules at this point in time.
     */
    private List<AuditWhatAbacRule> newRules;

    public ModifiedWhatAbacRules build() {
      ModifiedWhatAbacRules result = new ModifiedWhatAbacRules();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      result.oldRules = this.oldRules;
      result.newRules = this.newRules;
      return result;
    }

    /**
     * The old WHAT ABAC rules.
     */
    public Builder oldValue(List<WhatAbacRule> oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new WHAT ABAC rules.
     */
    public Builder newValue(List<WhatAbacRule> newValue) {
      this.newValue = newValue;
      return this;
    }

    /**
     * The old WHAT ABAC rules at this point in time.
     */
    public Builder oldRules(List<AuditWhatAbacRule> oldRules) {
      this.oldRules = oldRules;
      return this;
    }

    /**
     * The new WHAT ABAC rules at this point in time.
     */
    public Builder newRules(List<AuditWhatAbacRule> newRules) {
      this.newRules = newRules;
      return this;
    }
  }
}
