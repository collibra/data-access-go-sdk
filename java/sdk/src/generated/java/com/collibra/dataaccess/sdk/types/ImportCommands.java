package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Generated
public class ImportCommands {
  private UUID flowId;

  private List<ImportCommand> commands;

  public ImportCommands() {
  }

  public ImportCommands(UUID flowId, List<ImportCommand> commands) {
    this.flowId = flowId;
    this.commands = commands;
  }

  public UUID getFlowId() {
    return flowId;
  }

  public void setFlowId(UUID flowId) {
    this.flowId = flowId;
  }

  public List<ImportCommand> getCommands() {
    return commands;
  }

  public void setCommands(List<ImportCommand> commands) {
    this.commands = commands;
  }

  @Override
  public String toString() {
    return "ImportCommands{flowId='" + flowId + "', commands='" + commands + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ImportCommands that = (ImportCommands) o;
    return Objects.equals(flowId, that.flowId) &&
        Objects.equals(commands, that.commands);
  }

  @Override
  public int hashCode() {
    return Objects.hash(flowId, commands);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private UUID flowId;

    private List<ImportCommand> commands;

    public ImportCommands build() {
      ImportCommands result = new ImportCommands();
      result.flowId = this.flowId;
      result.commands = this.commands;
      return result;
    }

    public Builder flowId(UUID flowId) {
      this.flowId = flowId;
      return this;
    }

    public Builder commands(List<ImportCommand> commands) {
      this.commands = commands;
      return this;
    }
  }
}
