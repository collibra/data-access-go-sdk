package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFilterDetailBeneficiaryInput {
  private String id;

  private BeneficiaryType type;

  public AccessControlFilterDetailBeneficiaryInput() {
  }

  public AccessControlFilterDetailBeneficiaryInput(String id, BeneficiaryType type) {
    this.id = id;
    this.type = type;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public BeneficiaryType getType() {
    return type;
  }

  public void setType(BeneficiaryType type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "AccessControlFilterDetailBeneficiaryInput{id='" + id + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterDetailBeneficiaryInput that = (AccessControlFilterDetailBeneficiaryInput) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(type, that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, type);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private BeneficiaryType type;

    public AccessControlFilterDetailBeneficiaryInput build() {
      AccessControlFilterDetailBeneficiaryInput result = new AccessControlFilterDetailBeneficiaryInput();
      result.id = this.id;
      result.type = this.type;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder type(BeneficiaryType type) {
      this.type = type;
      return this;
    }
  }
}
