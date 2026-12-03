package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class StreamedPartFinishedImport {
  /**
   * The number of chunks sent for the part, numbered with chunkIndex 0 up to chunkCount - 1. When fewer arrived, the existing links are kept and the access control is marked incomplete.
   */
  private int chunkCount;

  public StreamedPartFinishedImport() {
  }

  public StreamedPartFinishedImport(int chunkCount) {
    this.chunkCount = chunkCount;
  }

  /**
   * The number of chunks sent for the part, numbered with chunkIndex 0 up to chunkCount - 1. When fewer arrived, the existing links are kept and the access control is marked incomplete.
   */
  public int getChunkCount() {
    return chunkCount;
  }

  public void setChunkCount(int chunkCount) {
    this.chunkCount = chunkCount;
  }

  @Override
  public String toString() {
    return "StreamedPartFinishedImport{chunkCount='" + chunkCount + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    StreamedPartFinishedImport that = (StreamedPartFinishedImport) o;
    return chunkCount == that.chunkCount;
  }

  @Override
  public int hashCode() {
    return Objects.hash(chunkCount);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The number of chunks sent for the part, numbered with chunkIndex 0 up to chunkCount - 1. When fewer arrived, the existing links are kept and the access control is marked incomplete.
     */
    private int chunkCount;

    public StreamedPartFinishedImport build() {
      StreamedPartFinishedImport result = new StreamedPartFinishedImport();
      result.chunkCount = this.chunkCount;
      return result;
    }

    /**
     * The number of chunks sent for the part, numbered with chunkIndex 0 up to chunkCount - 1. When fewer arrived, the existing links are kept and the access control is marked incomplete.
     */
    public Builder chunkCount(int chunkCount) {
      this.chunkCount = chunkCount;
      return this;
    }
  }
}
