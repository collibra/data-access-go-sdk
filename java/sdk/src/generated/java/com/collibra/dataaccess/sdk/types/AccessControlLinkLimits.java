package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlLinkLimits {
  /**
   * The maximum number of who items in a full replacement of the who list.
   */
  private int whoItemsPerReplacement;

  /**
   * The maximum number of static who links.
   */
  private int whoLinks;

  /**
   * The maximum number of access controls that can have this access control in their who list.
   */
  private int whatAccessControlLinks;

  /**
   * The maximum number of access controls that can have a linked access control in their who list before it can no longer be added as who item.
   */
  private int hierarchyFanIn;

  /**
   * The maximum number of data objects in a full replacement of the what list.
   */
  private int whatDataObjectsPerReplacement;

  /**
   * The maximum number of static what links to data objects.
   */
  private int whatDataObjectLinks;

  public AccessControlLinkLimits() {
  }

  public AccessControlLinkLimits(int whoItemsPerReplacement, int whoLinks,
      int whatAccessControlLinks, int hierarchyFanIn, int whatDataObjectsPerReplacement,
      int whatDataObjectLinks) {
    this.whoItemsPerReplacement = whoItemsPerReplacement;
    this.whoLinks = whoLinks;
    this.whatAccessControlLinks = whatAccessControlLinks;
    this.hierarchyFanIn = hierarchyFanIn;
    this.whatDataObjectsPerReplacement = whatDataObjectsPerReplacement;
    this.whatDataObjectLinks = whatDataObjectLinks;
  }

  /**
   * The maximum number of who items in a full replacement of the who list.
   */
  public int getWhoItemsPerReplacement() {
    return whoItemsPerReplacement;
  }

  public void setWhoItemsPerReplacement(int whoItemsPerReplacement) {
    this.whoItemsPerReplacement = whoItemsPerReplacement;
  }

  /**
   * The maximum number of static who links.
   */
  public int getWhoLinks() {
    return whoLinks;
  }

  public void setWhoLinks(int whoLinks) {
    this.whoLinks = whoLinks;
  }

  /**
   * The maximum number of access controls that can have this access control in their who list.
   */
  public int getWhatAccessControlLinks() {
    return whatAccessControlLinks;
  }

  public void setWhatAccessControlLinks(int whatAccessControlLinks) {
    this.whatAccessControlLinks = whatAccessControlLinks;
  }

  /**
   * The maximum number of access controls that can have a linked access control in their who list before it can no longer be added as who item.
   */
  public int getHierarchyFanIn() {
    return hierarchyFanIn;
  }

  public void setHierarchyFanIn(int hierarchyFanIn) {
    this.hierarchyFanIn = hierarchyFanIn;
  }

  /**
   * The maximum number of data objects in a full replacement of the what list.
   */
  public int getWhatDataObjectsPerReplacement() {
    return whatDataObjectsPerReplacement;
  }

  public void setWhatDataObjectsPerReplacement(int whatDataObjectsPerReplacement) {
    this.whatDataObjectsPerReplacement = whatDataObjectsPerReplacement;
  }

  /**
   * The maximum number of static what links to data objects.
   */
  public int getWhatDataObjectLinks() {
    return whatDataObjectLinks;
  }

  public void setWhatDataObjectLinks(int whatDataObjectLinks) {
    this.whatDataObjectLinks = whatDataObjectLinks;
  }

  @Override
  public String toString() {
    return "AccessControlLinkLimits{whoItemsPerReplacement='" + whoItemsPerReplacement + "', whoLinks='" + whoLinks + "', whatAccessControlLinks='" + whatAccessControlLinks + "', hierarchyFanIn='" + hierarchyFanIn + "', whatDataObjectsPerReplacement='" + whatDataObjectsPerReplacement + "', whatDataObjectLinks='" + whatDataObjectLinks + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlLinkLimits that = (AccessControlLinkLimits) o;
    return whoItemsPerReplacement == that.whoItemsPerReplacement &&
        whoLinks == that.whoLinks &&
        whatAccessControlLinks == that.whatAccessControlLinks &&
        hierarchyFanIn == that.hierarchyFanIn &&
        whatDataObjectsPerReplacement == that.whatDataObjectsPerReplacement &&
        whatDataObjectLinks == that.whatDataObjectLinks;
  }

  @Override
  public int hashCode() {
    return Objects.hash(whoItemsPerReplacement, whoLinks, whatAccessControlLinks, hierarchyFanIn, whatDataObjectsPerReplacement, whatDataObjectLinks);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The maximum number of who items in a full replacement of the who list.
     */
    private int whoItemsPerReplacement;

    /**
     * The maximum number of static who links.
     */
    private int whoLinks;

    /**
     * The maximum number of access controls that can have this access control in their who list.
     */
    private int whatAccessControlLinks;

    /**
     * The maximum number of access controls that can have a linked access control in their who list before it can no longer be added as who item.
     */
    private int hierarchyFanIn;

    /**
     * The maximum number of data objects in a full replacement of the what list.
     */
    private int whatDataObjectsPerReplacement;

    /**
     * The maximum number of static what links to data objects.
     */
    private int whatDataObjectLinks;

    public AccessControlLinkLimits build() {
      AccessControlLinkLimits result = new AccessControlLinkLimits();
      result.whoItemsPerReplacement = this.whoItemsPerReplacement;
      result.whoLinks = this.whoLinks;
      result.whatAccessControlLinks = this.whatAccessControlLinks;
      result.hierarchyFanIn = this.hierarchyFanIn;
      result.whatDataObjectsPerReplacement = this.whatDataObjectsPerReplacement;
      result.whatDataObjectLinks = this.whatDataObjectLinks;
      return result;
    }

    /**
     * The maximum number of who items in a full replacement of the who list.
     */
    public Builder whoItemsPerReplacement(int whoItemsPerReplacement) {
      this.whoItemsPerReplacement = whoItemsPerReplacement;
      return this;
    }

    /**
     * The maximum number of static who links.
     */
    public Builder whoLinks(int whoLinks) {
      this.whoLinks = whoLinks;
      return this;
    }

    /**
     * The maximum number of access controls that can have this access control in their who list.
     */
    public Builder whatAccessControlLinks(int whatAccessControlLinks) {
      this.whatAccessControlLinks = whatAccessControlLinks;
      return this;
    }

    /**
     * The maximum number of access controls that can have a linked access control in their who list before it can no longer be added as who item.
     */
    public Builder hierarchyFanIn(int hierarchyFanIn) {
      this.hierarchyFanIn = hierarchyFanIn;
      return this;
    }

    /**
     * The maximum number of data objects in a full replacement of the what list.
     */
    public Builder whatDataObjectsPerReplacement(int whatDataObjectsPerReplacement) {
      this.whatDataObjectsPerReplacement = whatDataObjectsPerReplacement;
      return this;
    }

    /**
     * The maximum number of static what links to data objects.
     */
    public Builder whatDataObjectLinks(int whatDataObjectLinks) {
      this.whatDataObjectLinks = whatDataObjectLinks;
      return this;
    }
  }
}
