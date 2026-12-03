package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFinishedImport {
  private String accessControlExternalId;

  /**
   * Set when the WHO was streamed. Without it, the WHO links are left untouched.
   */
  private StreamedPartFinishedImport who;

  /**
   * Set when the WHAT items were streamed. Without it, the WHAT links are left untouched.
   */
  private StreamedPartFinishedImport what;

  public AccessControlFinishedImport() {
  }

  public AccessControlFinishedImport(String accessControlExternalId, StreamedPartFinishedImport who,
      StreamedPartFinishedImport what) {
    this.accessControlExternalId = accessControlExternalId;
    this.who = who;
    this.what = what;
  }

  public String getAccessControlExternalId() {
    return accessControlExternalId;
  }

  public void setAccessControlExternalId(String accessControlExternalId) {
    this.accessControlExternalId = accessControlExternalId;
  }

  /**
   * Set when the WHO was streamed. Without it, the WHO links are left untouched.
   */
  public StreamedPartFinishedImport getWho() {
    return who;
  }

  public void setWho(StreamedPartFinishedImport who) {
    this.who = who;
  }

  /**
   * Set when the WHAT items were streamed. Without it, the WHAT links are left untouched.
   */
  public StreamedPartFinishedImport getWhat() {
    return what;
  }

  public void setWhat(StreamedPartFinishedImport what) {
    this.what = what;
  }

  @Override
  public String toString() {
    return "AccessControlFinishedImport{accessControlExternalId='" + accessControlExternalId + "', who='" + who + "', what='" + what + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFinishedImport that = (AccessControlFinishedImport) o;
    return Objects.equals(accessControlExternalId, that.accessControlExternalId) &&
        Objects.equals(who, that.who) &&
        Objects.equals(what, that.what);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlExternalId, who, what);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String accessControlExternalId;

    /**
     * Set when the WHO was streamed. Without it, the WHO links are left untouched.
     */
    private StreamedPartFinishedImport who;

    /**
     * Set when the WHAT items were streamed. Without it, the WHAT links are left untouched.
     */
    private StreamedPartFinishedImport what;

    public AccessControlFinishedImport build() {
      AccessControlFinishedImport result = new AccessControlFinishedImport();
      result.accessControlExternalId = this.accessControlExternalId;
      result.who = this.who;
      result.what = this.what;
      return result;
    }

    public Builder accessControlExternalId(String accessControlExternalId) {
      this.accessControlExternalId = accessControlExternalId;
      return this;
    }

    /**
     * Set when the WHO was streamed. Without it, the WHO links are left untouched.
     */
    public Builder who(StreamedPartFinishedImport who) {
      this.who = who;
      return this;
    }

    /**
     * Set when the WHAT items were streamed. Without it, the WHAT links are left untouched.
     */
    public Builder what(StreamedPartFinishedImport what) {
      this.what = what;
      return this;
    }
  }
}
