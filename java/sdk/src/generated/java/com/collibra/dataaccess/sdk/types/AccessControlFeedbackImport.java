package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlFeedbackImport {
  private String accessControlId;

  private String actualName;

  private String externalId;

  private String type;

  private List<String> errors;

  private List<String> warnings;

  private AccessControlFeedbackState state;

  /**
   * Diff-based alternative to `state`. Ignored when `state` is also set.
   */
  private AccessControlWhoFeedbackDelta whoDelta;

  private List<FilterRuleFeedbackImport> filterRuleFeedback;

  /**
   * Categorised errors sent alongside the free-text errors. The free-text errors remain as a fallback.
   */
  private List<StructuredErrorInput> structuredErrors;

  public AccessControlFeedbackImport() {
  }

  public AccessControlFeedbackImport(String accessControlId, String actualName, String externalId,
      String type, List<String> errors, List<String> warnings, AccessControlFeedbackState state,
      AccessControlWhoFeedbackDelta whoDelta, List<FilterRuleFeedbackImport> filterRuleFeedback,
      List<StructuredErrorInput> structuredErrors) {
    this.accessControlId = accessControlId;
    this.actualName = actualName;
    this.externalId = externalId;
    this.type = type;
    this.errors = errors;
    this.warnings = warnings;
    this.state = state;
    this.whoDelta = whoDelta;
    this.filterRuleFeedback = filterRuleFeedback;
    this.structuredErrors = structuredErrors;
  }

  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  public String getActualName() {
    return actualName;
  }

  public void setActualName(String actualName) {
    this.actualName = actualName;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  public List<String> getErrors() {
    return errors;
  }

  public void setErrors(List<String> errors) {
    this.errors = errors;
  }

  public List<String> getWarnings() {
    return warnings;
  }

  public void setWarnings(List<String> warnings) {
    this.warnings = warnings;
  }

  public AccessControlFeedbackState getState() {
    return state;
  }

  public void setState(AccessControlFeedbackState state) {
    this.state = state;
  }

  /**
   * Diff-based alternative to `state`. Ignored when `state` is also set.
   */
  public AccessControlWhoFeedbackDelta getWhoDelta() {
    return whoDelta;
  }

  public void setWhoDelta(AccessControlWhoFeedbackDelta whoDelta) {
    this.whoDelta = whoDelta;
  }

  public List<FilterRuleFeedbackImport> getFilterRuleFeedback() {
    return filterRuleFeedback;
  }

  public void setFilterRuleFeedback(List<FilterRuleFeedbackImport> filterRuleFeedback) {
    this.filterRuleFeedback = filterRuleFeedback;
  }

  /**
   * Categorised errors sent alongside the free-text errors. The free-text errors remain as a fallback.
   */
  public List<StructuredErrorInput> getStructuredErrors() {
    return structuredErrors;
  }

  public void setStructuredErrors(List<StructuredErrorInput> structuredErrors) {
    this.structuredErrors = structuredErrors;
  }

  @Override
  public String toString() {
    return "AccessControlFeedbackImport{accessControlId='" + accessControlId + "', actualName='" + actualName + "', externalId='" + externalId + "', type='" + type + "', errors='" + errors + "', warnings='" + warnings + "', state='" + state + "', whoDelta='" + whoDelta + "', filterRuleFeedback='" + filterRuleFeedback + "', structuredErrors='" + structuredErrors + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFeedbackImport that = (AccessControlFeedbackImport) o;
    return Objects.equals(accessControlId, that.accessControlId) &&
        Objects.equals(actualName, that.actualName) &&
        Objects.equals(externalId, that.externalId) &&
        Objects.equals(type, that.type) &&
        Objects.equals(errors, that.errors) &&
        Objects.equals(warnings, that.warnings) &&
        Objects.equals(state, that.state) &&
        Objects.equals(whoDelta, that.whoDelta) &&
        Objects.equals(filterRuleFeedback, that.filterRuleFeedback) &&
        Objects.equals(structuredErrors, that.structuredErrors);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlId, actualName, externalId, type, errors, warnings, state, whoDelta, filterRuleFeedback, structuredErrors);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String accessControlId;

    private String actualName;

    private String externalId;

    private String type;

    private List<String> errors;

    private List<String> warnings;

    private AccessControlFeedbackState state;

    /**
     * Diff-based alternative to `state`. Ignored when `state` is also set.
     */
    private AccessControlWhoFeedbackDelta whoDelta;

    private List<FilterRuleFeedbackImport> filterRuleFeedback;

    /**
     * Categorised errors sent alongside the free-text errors. The free-text errors remain as a fallback.
     */
    private List<StructuredErrorInput> structuredErrors;

    public AccessControlFeedbackImport build() {
      AccessControlFeedbackImport result = new AccessControlFeedbackImport();
      result.accessControlId = this.accessControlId;
      result.actualName = this.actualName;
      result.externalId = this.externalId;
      result.type = this.type;
      result.errors = this.errors;
      result.warnings = this.warnings;
      result.state = this.state;
      result.whoDelta = this.whoDelta;
      result.filterRuleFeedback = this.filterRuleFeedback;
      result.structuredErrors = this.structuredErrors;
      return result;
    }

    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }

    public Builder actualName(String actualName) {
      this.actualName = actualName;
      return this;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }

    public Builder errors(List<String> errors) {
      this.errors = errors;
      return this;
    }

    public Builder warnings(List<String> warnings) {
      this.warnings = warnings;
      return this;
    }

    public Builder state(AccessControlFeedbackState state) {
      this.state = state;
      return this;
    }

    /**
     * Diff-based alternative to `state`. Ignored when `state` is also set.
     */
    public Builder whoDelta(AccessControlWhoFeedbackDelta whoDelta) {
      this.whoDelta = whoDelta;
      return this;
    }

    public Builder filterRuleFeedback(List<FilterRuleFeedbackImport> filterRuleFeedback) {
      this.filterRuleFeedback = filterRuleFeedback;
      return this;
    }

    /**
     * Categorised errors sent alongside the free-text errors. The free-text errors remain as a fallback.
     */
    public Builder structuredErrors(List<StructuredErrorInput> structuredErrors) {
      this.structuredErrors = structuredErrors;
      return this;
    }
  }
}
