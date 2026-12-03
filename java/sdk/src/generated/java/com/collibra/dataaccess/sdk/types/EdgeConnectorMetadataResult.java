package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "__typename"
)
@JsonSubTypes({
    @JsonSubTypes.Type(value = EdgeConnectorMetadata.class, name = "EdgeConnectorMetadata"),
    @JsonSubTypes.Type(value = PermissionDeniedError.class, name = "PermissionDeniedError")
})
public interface EdgeConnectorMetadataResult {
}
