package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Input type for creating and updating access requests.
 */
@Generated
public class AccessRequestInput {
  /**
   * The display name for the access request.
   */
  private String name;

  /**
   * The description for the access request.
   */
  private String description;

  /**
   * The beneficiaries for the access request.
   */
  private AccessRequestWhoInput who;

  /**
   * The WHAT items for the acccess request.
   */
  private List<AccessRequestWhatInput> what;

  /**
   * Optional expiration date for the request.
   */
  private Instant implementationExpiresAt;

  /**
   * If true, any expiration date can be set by the implementer to satisfy the request.
   */
  private Boolean anyExpirationAllowed;

  private String availableInDataSource;

  private String workflowInstanceId;

  /**
   * The Collibra Catalog Asset that originated this access request.
   */
  private CatalogAssetInput catalogAsset;

  /**
   * Optional list of Mask or FilterRule exceptions. When non-empty, a GrantVariation is created for the requester instead of the standard Grant flow.
   */
  private List<AccessRequestExceptionInput> exceptions;

  public AccessRequestInput() {
  }

  public AccessRequestInput(String name, String description, AccessRequestWhoInput who,
      List<AccessRequestWhatInput> what, Instant implementationExpiresAt,
      Boolean anyExpirationAllowed, String availableInDataSource, String workflowInstanceId,
      CatalogAssetInput catalogAsset, List<AccessRequestExceptionInput> exceptions) {
    this.name = name;
    this.description = description;
    this.who = who;
    this.what = what;
    this.implementationExpiresAt = implementationExpiresAt;
    this.anyExpirationAllowed = anyExpirationAllowed;
    this.availableInDataSource = availableInDataSource;
    this.workflowInstanceId = workflowInstanceId;
    this.catalogAsset = catalogAsset;
    this.exceptions = exceptions;
  }

  /**
   * The display name for the access request.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The description for the access request.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * The beneficiaries for the access request.
   */
  public AccessRequestWhoInput getWho() {
    return who;
  }

  public void setWho(AccessRequestWhoInput who) {
    this.who = who;
  }

  /**
   * The WHAT items for the acccess request.
   */
  public List<AccessRequestWhatInput> getWhat() {
    return what;
  }

  public void setWhat(List<AccessRequestWhatInput> what) {
    this.what = what;
  }

  /**
   * Optional expiration date for the request.
   */
  public Instant getImplementationExpiresAt() {
    return implementationExpiresAt;
  }

  public void setImplementationExpiresAt(Instant implementationExpiresAt) {
    this.implementationExpiresAt = implementationExpiresAt;
  }

  /**
   * If true, any expiration date can be set by the implementer to satisfy the request.
   */
  public Boolean getAnyExpirationAllowed() {
    return anyExpirationAllowed;
  }

  public void setAnyExpirationAllowed(Boolean anyExpirationAllowed) {
    this.anyExpirationAllowed = anyExpirationAllowed;
  }

  public String getAvailableInDataSource() {
    return availableInDataSource;
  }

  public void setAvailableInDataSource(String availableInDataSource) {
    this.availableInDataSource = availableInDataSource;
  }

  public String getWorkflowInstanceId() {
    return workflowInstanceId;
  }

  public void setWorkflowInstanceId(String workflowInstanceId) {
    this.workflowInstanceId = workflowInstanceId;
  }

  /**
   * The Collibra Catalog Asset that originated this access request.
   */
  public CatalogAssetInput getCatalogAsset() {
    return catalogAsset;
  }

  public void setCatalogAsset(CatalogAssetInput catalogAsset) {
    this.catalogAsset = catalogAsset;
  }

  /**
   * Optional list of Mask or FilterRule exceptions. When non-empty, a GrantVariation is created for the requester instead of the standard Grant flow.
   */
  public List<AccessRequestExceptionInput> getExceptions() {
    return exceptions;
  }

  public void setExceptions(List<AccessRequestExceptionInput> exceptions) {
    this.exceptions = exceptions;
  }

  @Override
  public String toString() {
    return "AccessRequestInput{name='" + name + "', description='" + description + "', who='" + who + "', what='" + what + "', implementationExpiresAt='" + implementationExpiresAt + "', anyExpirationAllowed='" + anyExpirationAllowed + "', availableInDataSource='" + availableInDataSource + "', workflowInstanceId='" + workflowInstanceId + "', catalogAsset='" + catalogAsset + "', exceptions='" + exceptions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestInput that = (AccessRequestInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(who, that.who) &&
        Objects.equals(what, that.what) &&
        Objects.equals(implementationExpiresAt, that.implementationExpiresAt) &&
        Objects.equals(anyExpirationAllowed, that.anyExpirationAllowed) &&
        Objects.equals(availableInDataSource, that.availableInDataSource) &&
        Objects.equals(workflowInstanceId, that.workflowInstanceId) &&
        Objects.equals(catalogAsset, that.catalogAsset) &&
        Objects.equals(exceptions, that.exceptions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, description, who, what, implementationExpiresAt, anyExpirationAllowed, availableInDataSource, workflowInstanceId, catalogAsset, exceptions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The display name for the access request.
     */
    private String name;

    /**
     * The description for the access request.
     */
    private String description;

    /**
     * The beneficiaries for the access request.
     */
    private AccessRequestWhoInput who;

    /**
     * The WHAT items for the acccess request.
     */
    private List<AccessRequestWhatInput> what;

    /**
     * Optional expiration date for the request.
     */
    private Instant implementationExpiresAt;

    /**
     * If true, any expiration date can be set by the implementer to satisfy the request.
     */
    private Boolean anyExpirationAllowed;

    private String availableInDataSource;

    private String workflowInstanceId;

    /**
     * The Collibra Catalog Asset that originated this access request.
     */
    private CatalogAssetInput catalogAsset;

    /**
     * Optional list of Mask or FilterRule exceptions. When non-empty, a GrantVariation is created for the requester instead of the standard Grant flow.
     */
    private List<AccessRequestExceptionInput> exceptions;

    public AccessRequestInput build() {
      AccessRequestInput result = new AccessRequestInput();
      result.name = this.name;
      result.description = this.description;
      result.who = this.who;
      result.what = this.what;
      result.implementationExpiresAt = this.implementationExpiresAt;
      result.anyExpirationAllowed = this.anyExpirationAllowed;
      result.availableInDataSource = this.availableInDataSource;
      result.workflowInstanceId = this.workflowInstanceId;
      result.catalogAsset = this.catalogAsset;
      result.exceptions = this.exceptions;
      return result;
    }

    /**
     * The display name for the access request.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The description for the access request.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * The beneficiaries for the access request.
     */
    public Builder who(AccessRequestWhoInput who) {
      this.who = who;
      return this;
    }

    /**
     * The WHAT items for the acccess request.
     */
    public Builder what(List<AccessRequestWhatInput> what) {
      this.what = what;
      return this;
    }

    /**
     * Optional expiration date for the request.
     */
    public Builder implementationExpiresAt(Instant implementationExpiresAt) {
      this.implementationExpiresAt = implementationExpiresAt;
      return this;
    }

    /**
     * If true, any expiration date can be set by the implementer to satisfy the request.
     */
    public Builder anyExpirationAllowed(Boolean anyExpirationAllowed) {
      this.anyExpirationAllowed = anyExpirationAllowed;
      return this;
    }

    public Builder availableInDataSource(String availableInDataSource) {
      this.availableInDataSource = availableInDataSource;
      return this;
    }

    public Builder workflowInstanceId(String workflowInstanceId) {
      this.workflowInstanceId = workflowInstanceId;
      return this;
    }

    /**
     * The Collibra Catalog Asset that originated this access request.
     */
    public Builder catalogAsset(CatalogAssetInput catalogAsset) {
      this.catalogAsset = catalogAsset;
      return this;
    }

    /**
     * Optional list of Mask or FilterRule exceptions. When non-empty, a GrantVariation is created for the requester instead of the standard Grant flow.
     */
    public Builder exceptions(List<AccessRequestExceptionInput> exceptions) {
      this.exceptions = exceptions;
      return this;
    }
  }
}
