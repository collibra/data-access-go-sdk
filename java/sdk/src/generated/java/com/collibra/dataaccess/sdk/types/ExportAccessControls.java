package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class ExportAccessControls implements ExportAccessControlsResult {
  private int lastSequenceId;

  private List<ExportedItem> accessControls;

  public ExportAccessControls() {
  }

  public ExportAccessControls(int lastSequenceId, List<ExportedItem> accessControls) {
    this.lastSequenceId = lastSequenceId;
    this.accessControls = accessControls;
  }

  public int getLastSequenceId() {
    return lastSequenceId;
  }

  public void setLastSequenceId(int lastSequenceId) {
    this.lastSequenceId = lastSequenceId;
  }

  public List<ExportedItem> getAccessControls() {
    return accessControls;
  }

  public void setAccessControls(List<ExportedItem> accessControls) {
    this.accessControls = accessControls;
  }

  @Override
  public String toString() {
    return "ExportAccessControls{lastSequenceId='" + lastSequenceId + "', accessControls='" + accessControls + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportAccessControls that = (ExportAccessControls) o;
    return lastSequenceId == that.lastSequenceId &&
        Objects.equals(accessControls, that.accessControls);
  }

  @Override
  public int hashCode() {
    return Objects.hash(lastSequenceId, accessControls);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private int lastSequenceId;

    private List<ExportedItem> accessControls;

    public ExportAccessControls build() {
      ExportAccessControls result = new ExportAccessControls();
      result.lastSequenceId = this.lastSequenceId;
      result.accessControls = this.accessControls;
      return result;
    }

    public Builder lastSequenceId(int lastSequenceId) {
      this.lastSequenceId = lastSequenceId;
      return this;
    }

    public Builder accessControls(List<ExportedItem> accessControls) {
      this.accessControls = accessControls;
      return this;
    }
  }
}
