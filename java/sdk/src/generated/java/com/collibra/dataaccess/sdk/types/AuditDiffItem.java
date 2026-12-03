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
    @JsonSubTypes.Type(value = AccessControlAuditLog.class, name = "AccessControlAuditLog"),
    @JsonSubTypes.Type(value = AccessControlWhatAuditLog.class, name = "AccessControlWhatAuditLog"),
    @JsonSubTypes.Type(value = AccessControlWhoAuditLog.class, name = "AccessControlWhoAuditLog"),
    @JsonSubTypes.Type(value = RoleAssignmentAuditLog.class, name = "RoleAssignmentAuditLog"),
    @JsonSubTypes.Type(value = AccessControlDataSourceAuditLog.class, name = "AccessControlDataSourceAuditLog"),
    @JsonSubTypes.Type(value = AccessControlWhatAccessControlAuditLog.class, name = "AccessControlWhatAccessControlAuditLog"),
    @JsonSubTypes.Type(value = AccessControlAbacScopeAuditLog.class, name = "AccessControlAbacScopeAuditLog")
})
public interface AuditDiffItem {
}
