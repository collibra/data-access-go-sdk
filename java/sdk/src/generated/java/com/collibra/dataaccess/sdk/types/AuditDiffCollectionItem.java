package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AuditDiffCollectionItem {
  private ObjectAction action;

  private AuditDiffItem item;

  public AuditDiffCollectionItem() {
  }

  public AuditDiffCollectionItem(ObjectAction action, AuditDiffItem item) {
    this.action = action;
    this.item = item;
  }

  public ObjectAction getAction() {
    return action;
  }

  public void setAction(ObjectAction action) {
    this.action = action;
  }

  public AuditDiffItem getItem() {
    return item;
  }

  public void setItem(AuditDiffItem item) {
    this.item = item;
  }

  @Override
  public String toString() {
    return "AuditDiffCollectionItem{action='" + action + "', item='" + item + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditDiffCollectionItem that = (AuditDiffCollectionItem) o;
    return Objects.equals(action, that.action) &&
        Objects.equals(item, that.item);
  }

  @Override
  public int hashCode() {
    return Objects.hash(action, item);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private ObjectAction action;

    private AuditDiffItem item;

    public AuditDiffCollectionItem build() {
      AuditDiffCollectionItem result = new AuditDiffCollectionItem();
      result.action = this.action;
      result.item = this.item;
      return result;
    }

    public Builder action(ObjectAction action) {
      this.action = action;
      return this;
    }

    public Builder item(AuditDiffItem item) {
      this.item = item;
      return this;
    }
  }
}
