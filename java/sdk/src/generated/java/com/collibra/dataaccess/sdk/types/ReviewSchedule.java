package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class ReviewSchedule implements ReviewScheduleResult {
  private String id;

  private String name;

  private String description;

  private ReviewFrequency frequency;

  private List<String> dataObjectScopeIds;

  private boolean enabled;

  private Instant createdAt;

  private Instant modifiedAt;

  /**
   * The user who created this schedule.
   */
  private User createdBy;

  /**
   * The user who last modified this schedule.
   */
  private User modifiedBy;

  private List<ReviewScheduleAccessControlTypes> types;

  public ReviewSchedule() {
  }

  public ReviewSchedule(String id, String name, String description, ReviewFrequency frequency,
      List<String> dataObjectScopeIds, boolean enabled, Instant createdAt, Instant modifiedAt,
      User createdBy, User modifiedBy, List<ReviewScheduleAccessControlTypes> types) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.frequency = frequency;
    this.dataObjectScopeIds = dataObjectScopeIds;
    this.enabled = enabled;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.createdBy = createdBy;
    this.modifiedBy = modifiedBy;
    this.types = types;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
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

  public List<String> getDataObjectScopeIds() {
    return dataObjectScopeIds;
  }

  public void setDataObjectScopeIds(List<String> dataObjectScopeIds) {
    this.dataObjectScopeIds = dataObjectScopeIds;
  }

  public boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * The user who created this schedule.
   */
  public User getCreatedBy() {
    return createdBy;
  }

  public void setCreatedBy(User createdBy) {
    this.createdBy = createdBy;
  }

  /**
   * The user who last modified this schedule.
   */
  public User getModifiedBy() {
    return modifiedBy;
  }

  public void setModifiedBy(User modifiedBy) {
    this.modifiedBy = modifiedBy;
  }

  public List<ReviewScheduleAccessControlTypes> getTypes() {
    return types;
  }

  public void setTypes(List<ReviewScheduleAccessControlTypes> types) {
    this.types = types;
  }

  @Override
  public String toString() {
    return "ReviewSchedule{id='" + id + "', name='" + name + "', description='" + description + "', frequency='" + frequency + "', dataObjectScopeIds='" + dataObjectScopeIds + "', enabled='" + enabled + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', createdBy='" + createdBy + "', modifiedBy='" + modifiedBy + "', types='" + types + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ReviewSchedule that = (ReviewSchedule) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(frequency, that.frequency) &&
        Objects.equals(dataObjectScopeIds, that.dataObjectScopeIds) &&
        enabled == that.enabled &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(createdBy, that.createdBy) &&
        Objects.equals(modifiedBy, that.modifiedBy) &&
        Objects.equals(types, that.types);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, frequency, dataObjectScopeIds, enabled, createdAt, modifiedAt, createdBy, modifiedBy, types);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private String name;

    private String description;

    private ReviewFrequency frequency;

    private List<String> dataObjectScopeIds;

    private boolean enabled;

    private Instant createdAt;

    private Instant modifiedAt;

    /**
     * The user who created this schedule.
     */
    private User createdBy;

    /**
     * The user who last modified this schedule.
     */
    private User modifiedBy;

    private List<ReviewScheduleAccessControlTypes> types;

    public ReviewSchedule build() {
      ReviewSchedule result = new ReviewSchedule();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.frequency = this.frequency;
      result.dataObjectScopeIds = this.dataObjectScopeIds;
      result.enabled = this.enabled;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.createdBy = this.createdBy;
      result.modifiedBy = this.modifiedBy;
      result.types = this.types;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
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

    public Builder dataObjectScopeIds(List<String> dataObjectScopeIds) {
      this.dataObjectScopeIds = dataObjectScopeIds;
      return this;
    }

    public Builder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * The user who created this schedule.
     */
    public Builder createdBy(User createdBy) {
      this.createdBy = createdBy;
      return this;
    }

    /**
     * The user who last modified this schedule.
     */
    public Builder modifiedBy(User modifiedBy) {
      this.modifiedBy = modifiedBy;
      return this;
    }

    public Builder types(List<ReviewScheduleAccessControlTypes> types) {
      this.types = types;
      return this;
    }
  }
}
