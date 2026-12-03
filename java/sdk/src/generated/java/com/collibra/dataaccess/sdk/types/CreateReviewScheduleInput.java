package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class CreateReviewScheduleInput {
  private String name;

  private String description;

  private ReviewFrequency frequency;

  private List<ReviewScheduleTypeInput> types;

  private List<String> dataObjectScopeIds;

  private Boolean enabled;

  public CreateReviewScheduleInput() {
  }

  public CreateReviewScheduleInput(String name, String description, ReviewFrequency frequency,
      List<ReviewScheduleTypeInput> types, List<String> dataObjectScopeIds, Boolean enabled) {
    this.name = name;
    this.description = description;
    this.frequency = frequency;
    this.types = types;
    this.dataObjectScopeIds = dataObjectScopeIds;
    this.enabled = enabled;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public ReviewFrequency getFrequency() {
    return frequency;
  }

  public void setFrequency(ReviewFrequency frequency) {
    this.frequency = frequency;
  }

  public List<ReviewScheduleTypeInput> getTypes() {
    return types;
  }

  public void setTypes(List<ReviewScheduleTypeInput> types) {
    this.types = types;
  }

  public List<String> getDataObjectScopeIds() {
    return dataObjectScopeIds;
  }

  public void setDataObjectScopeIds(List<String> dataObjectScopeIds) {
    this.dataObjectScopeIds = dataObjectScopeIds;
  }

  public Boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(Boolean enabled) {
    this.enabled = enabled;
  }

  @Override
  public String toString() {
    return "CreateReviewScheduleInput{name='" + name + "', description='" + description + "', frequency='" + frequency + "', types='" + types + "', dataObjectScopeIds='" + dataObjectScopeIds + "', enabled='" + enabled + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CreateReviewScheduleInput that = (CreateReviewScheduleInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(frequency, that.frequency) &&
        Objects.equals(types, that.types) &&
        Objects.equals(dataObjectScopeIds, that.dataObjectScopeIds) &&
        Objects.equals(enabled, that.enabled);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, description, frequency, types, dataObjectScopeIds, enabled);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String name;

    private String description;

    private ReviewFrequency frequency;

    private List<ReviewScheduleTypeInput> types;

    private List<String> dataObjectScopeIds;

    private Boolean enabled;

    public CreateReviewScheduleInput build() {
      CreateReviewScheduleInput result = new CreateReviewScheduleInput();
      result.name = this.name;
      result.description = this.description;
      result.frequency = this.frequency;
      result.types = this.types;
      result.dataObjectScopeIds = this.dataObjectScopeIds;
      result.enabled = this.enabled;
      return result;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder frequency(ReviewFrequency frequency) {
      this.frequency = frequency;
      return this;
    }

    public Builder types(List<ReviewScheduleTypeInput> types) {
      this.types = types;
      return this;
    }

    public Builder dataObjectScopeIds(List<String> dataObjectScopeIds) {
      this.dataObjectScopeIds = dataObjectScopeIds;
      return this;
    }

    public Builder enabled(Boolean enabled) {
      this.enabled = enabled;
      return this;
    }
  }
}
