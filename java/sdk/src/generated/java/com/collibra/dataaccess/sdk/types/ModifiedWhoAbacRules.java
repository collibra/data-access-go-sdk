package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents the change to the WHO ABAC rules of an access control.
 */
@Generated
public class ModifiedWhoAbacRules {
  /**
   * The old WHO ABAC rules.
   */
  private List<WhoAbacRule> oldValue;

  /**
   * The new WHO ABAC rules.
   */
  private List<WhoAbacRule> newValue;

  /**
   * The old WHO ABAC rules at this point in time.
   */
  private List<AuditWhoAbacRule> oldRules;

  /**
   * The new WHO ABAC rules at this point in time.
   */
  private List<AuditWhoAbacRule> newRules;

  public ModifiedWhoAbacRules() {
  }

  public ModifiedWhoAbacRules(List<WhoAbacRule> oldValue, List<WhoAbacRule> newValue,
      List<AuditWhoAbacRule> oldRules, List<AuditWhoAbacRule> newRules) {
    this.oldValue = oldValue;
    this.newValue = newValue;
    this.oldRules = oldRules;
    this.newRules = newRules;
  }

  /**
   * The old WHO ABAC rules.
   */
  public List<WhoAbacRule> getOldValue() {
    return oldValue;
  }

  public void setOldValue(List<WhoAbacRule> oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new WHO ABAC rules.
   */
  public List<WhoAbacRule> getNewValue() {
    return newValue;
  }

  public void setNewValue(List<WhoAbacRule> newValue) {
    this.newValue = newValue;
  }

  /**
   * The old WHO ABAC rules at this point in time.
   */
  public List<AuditWhoAbacRule> getOldRules() {
    return oldRules;
  }

  public void setOldRules(List<AuditWhoAbacRule> oldRules) {
    this.oldRules = oldRules;
  }

  /**
   * The new WHO ABAC rules at this point in time.
   */
  public List<AuditWhoAbacRule> getNewRules() {
    return newRules;
  }

  public void setNewRules(List<AuditWhoAbacRule> newRules) {
    this.newRules = newRules;
  }

  @Override
  public String toString() {
    return "ModifiedWhoAbacRules{oldValue='" + oldValue + "', newValue='" + newValue + "', oldRules='" + oldRules + "', newRules='" + newRules + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedWhoAbacRules that = (ModifiedWhoAbacRules) o;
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
     * The old WHO ABAC rules.
     */
    private List<WhoAbacRule> oldValue;

    /**
     * The new WHO ABAC rules.
     */
    private List<WhoAbacRule> newValue;

    /**
     * The old WHO ABAC rules at this point in time.
     */
    private List<AuditWhoAbacRule> oldRules;

    /**
     * The new WHO ABAC rules at this point in time.
     */
    private List<AuditWhoAbacRule> newRules;

    public ModifiedWhoAbacRules build() {
      ModifiedWhoAbacRules result = new ModifiedWhoAbacRules();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      result.oldRules = this.oldRules;
      result.newRules = this.newRules;
      return result;
    }

    /**
     * The old WHO ABAC rules.
     */
    public Builder oldValue(List<WhoAbacRule> oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new WHO ABAC rules.
     */
    public Builder newValue(List<WhoAbacRule> newValue) {
      this.newValue = newValue;
      return this;
    }

    /**
     * The old WHO ABAC rules at this point in time.
     */
    public Builder oldRules(List<AuditWhoAbacRule> oldRules) {
      this.oldRules = oldRules;
      return this;
    }

    /**
     * The new WHO ABAC rules at this point in time.
     */
    public Builder newRules(List<AuditWhoAbacRule> newRules) {
      this.newRules = newRules;
      return this;
    }
  }
}
