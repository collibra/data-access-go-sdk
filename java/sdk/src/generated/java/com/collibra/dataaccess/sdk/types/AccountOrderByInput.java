package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for the accounts list.
 */
@Generated
public class AccountOrderByInput {
  private Sort name;

  private Sort accountName;

  private Sort email;

  public AccountOrderByInput() {
  }

  public AccountOrderByInput(Sort name, Sort accountName, Sort email) {
    this.name = name;
    this.accountName = accountName;
    this.email = email;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  public Sort getAccountName() {
    return accountName;
  }

  public void setAccountName(Sort accountName) {
    this.accountName = accountName;
  }

  public Sort getEmail() {
    return email;
  }

  public void setEmail(Sort email) {
    this.email = email;
  }

  @Override
  public String toString() {
    return "AccountOrderByInput{name='" + name + "', accountName='" + accountName + "', email='" + email + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccountOrderByInput that = (AccountOrderByInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(accountName, that.accountName) &&
        Objects.equals(email, that.email);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, accountName, email);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    private Sort accountName;

    private Sort email;

    public AccountOrderByInput build() {
      AccountOrderByInput result = new AccountOrderByInput();
      result.name = this.name;
      result.accountName = this.accountName;
      result.email = this.email;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }

    public Builder accountName(Sort accountName) {
      this.accountName = accountName;
      return this;
    }

    public Builder email(Sort email) {
      this.email = email;
      return this;
    }
  }
}
