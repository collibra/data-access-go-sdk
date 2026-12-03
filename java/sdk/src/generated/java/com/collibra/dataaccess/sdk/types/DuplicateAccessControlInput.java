package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for duplicating an access control.
 */
@Generated
public class DuplicateAccessControlInput {
  /**
   * Name of the new access control. Defaults to `Copy of {name of the source}`.
   */
  private String name;

  /**
   * Naming hint for the new access control.
   */
  private String namingHint;

  /**
   * Description of the new access control. Defaults to the description of the source.
   */
  private String description;

  /**
   * State of the new access control. Defaults to `Active`.
   */
  private AccessControlState state;

  /**
   * The data sources of the new access control. When provided, only the WHAT items and the WHO access controls belonging to these data sources are copied.
   * When omitted, the data sources of the source and all selected items are copied.
   */
  private List<String> dataSources;

  /**
   * The WHAT parts to copy.
   */
  private DuplicateAccessControlWhatInput what;

  /**
   * The WHO parts to copy.
   */
  private DuplicateAccessControlWhoInput who;

  public DuplicateAccessControlInput() {
  }

  public DuplicateAccessControlInput(String name, String namingHint, String description,
      AccessControlState state, List<String> dataSources, DuplicateAccessControlWhatInput what,
      DuplicateAccessControlWhoInput who) {
    this.name = name;
    this.namingHint = namingHint;
    this.description = description;
    this.state = state;
    this.dataSources = dataSources;
    this.what = what;
    this.who = who;
  }

  /**
   * Name of the new access control. Defaults to `Copy of {name of the source}`.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * Naming hint for the new access control.
   */
  public String getNamingHint() {
    return namingHint;
  }

  public void setNamingHint(String namingHint) {
    this.namingHint = namingHint;
  }

  /**
   * Description of the new access control. Defaults to the description of the source.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * State of the new access control. Defaults to `Active`.
   */
  public AccessControlState getState() {
    return state;
  }

  public void setState(AccessControlState state) {
    this.state = state;
  }

  /**
   * The data sources of the new access control. When provided, only the WHAT items and the WHO access controls belonging to these data sources are copied.
   * When omitted, the data sources of the source and all selected items are copied.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * The WHAT parts to copy.
   */
  public DuplicateAccessControlWhatInput getWhat() {
    return what;
  }

  public void setWhat(DuplicateAccessControlWhatInput what) {
    this.what = what;
  }

  /**
   * The WHO parts to copy.
   */
  public DuplicateAccessControlWhoInput getWho() {
    return who;
  }

  public void setWho(DuplicateAccessControlWhoInput who) {
    this.who = who;
  }

  @Override
  public String toString() {
    return "DuplicateAccessControlInput{name='" + name + "', namingHint='" + namingHint + "', description='" + description + "', state='" + state + "', dataSources='" + dataSources + "', what='" + what + "', who='" + who + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DuplicateAccessControlInput that = (DuplicateAccessControlInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(namingHint, that.namingHint) &&
        Objects.equals(description, that.description) &&
        Objects.equals(state, that.state) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(what, that.what) &&
        Objects.equals(who, that.who);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, namingHint, description, state, dataSources, what, who);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Name of the new access control. Defaults to `Copy of {name of the source}`.
     */
    private String name;

    /**
     * Naming hint for the new access control.
     */
    private String namingHint;

    /**
     * Description of the new access control. Defaults to the description of the source.
     */
    private String description;

    /**
     * State of the new access control. Defaults to `Active`.
     */
    private AccessControlState state;

    /**
     * The data sources of the new access control. When provided, only the WHAT items and the WHO access controls belonging to these data sources are copied.
     * When omitted, the data sources of the source and all selected items are copied.
     */
    private List<String> dataSources;

    /**
     * The WHAT parts to copy.
     */
    private DuplicateAccessControlWhatInput what;

    /**
     * The WHO parts to copy.
     */
    private DuplicateAccessControlWhoInput who;

    public DuplicateAccessControlInput build() {
      DuplicateAccessControlInput result = new DuplicateAccessControlInput();
      result.name = this.name;
      result.namingHint = this.namingHint;
      result.description = this.description;
      result.state = this.state;
      result.dataSources = this.dataSources;
      result.what = this.what;
      result.who = this.who;
      return result;
    }

    /**
     * Name of the new access control. Defaults to `Copy of {name of the source}`.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * Naming hint for the new access control.
     */
    public Builder namingHint(String namingHint) {
      this.namingHint = namingHint;
      return this;
    }

    /**
     * Description of the new access control. Defaults to the description of the source.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * State of the new access control. Defaults to `Active`.
     */
    public Builder state(AccessControlState state) {
      this.state = state;
      return this;
    }

    /**
     * The data sources of the new access control. When provided, only the WHAT items and the WHO access controls belonging to these data sources are copied.
     * When omitted, the data sources of the source and all selected items are copied.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * The WHAT parts to copy.
     */
    public Builder what(DuplicateAccessControlWhatInput what) {
      this.what = what;
      return this;
    }

    /**
     * The WHO parts to copy.
     */
    public Builder who(DuplicateAccessControlWhoInput who) {
      this.who = who;
      return this;
    }
  }
}
