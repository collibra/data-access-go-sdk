package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportOwner {
  private String email;

  private String accountName;

  private String accessControlName;

  public ExportOwner() {
  }

  public ExportOwner(String email, String accountName, String accessControlName) {
    this.email = email;
    this.accountName = accountName;
    this.accessControlName = accessControlName;
  }

  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  public String getAccountName() {
    return accountName;
  }

  public void setAccountName(String accountName) {
    this.accountName = accountName;
  }

  public String getAccessControlName() {
    return accessControlName;
  }

  public void setAccessControlName(String accessControlName) {
    this.accessControlName = accessControlName;
  }

  @Override
  public String toString() {
    return "ExportOwner{email='" + email + "', accountName='" + accountName + "', accessControlName='" + accessControlName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportOwner that = (ExportOwner) o;
    return Objects.equals(email, that.email) &&
        Objects.equals(accountName, that.accountName) &&
        Objects.equals(accessControlName, that.accessControlName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(email, accountName, accessControlName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String email;

    private String accountName;

    private String accessControlName;

    public ExportOwner build() {
      ExportOwner result = new ExportOwner();
      result.email = this.email;
      result.accountName = this.accountName;
      result.accessControlName = this.accessControlName;
      return result;
    }

    public Builder email(String email) {
      this.email = email;
      return this;
    }

    public Builder accountName(String accountName) {
      this.accountName = accountName;
      return this;
    }

    public Builder accessControlName(String accessControlName) {
      this.accessControlName = accessControlName;
      return this;
    }
  }
}
