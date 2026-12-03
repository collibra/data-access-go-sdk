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
    @JsonSubTypes.Type(value = EdgeSiteUpdateResponse.class, name = "EdgeSiteUpdateResponse"),
    @JsonSubTypes.Type(value = PermissionDeniedError.class, name = "PermissionDeniedError")
})
public interface EdgeSiteUpdateResult {
}
