package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.String;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "__typename"
)
@JsonSubTypes({
    @JsonSubTypes.Type(value = AccessGraphChildEdgeProps.class, name = "AccessGraphChildEdgeProps"),
    @JsonSubTypes.Type(value = AccessGraphMemberEdgeProps.class, name = "AccessGraphMemberEdgeProps"),
    @JsonSubTypes.Type(value = AccessGraphWhatEdgeProps.class, name = "AccessGraphWhatEdgeProps"),
    @JsonSubTypes.Type(value = AccessGraphWhoEdgeProps.class, name = "AccessGraphWhoEdgeProps")
})
public interface EdgeProps {
  String getEdgeName();

  void setEdgeName(String edgeName);
}
