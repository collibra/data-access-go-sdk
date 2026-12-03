package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.List;

import com.collibra.dataaccess.sdk.types.RoleAssignmentFilterInput;
import com.collibra.dataaccess.sdk.types.RoleAssignmentOrderInput;

/** Options of the {@code listRoleAssignments*} methods of {@link RoleClient}. */
public final class RoleAssignmentListOptions {
    private final List<RoleAssignmentOrderInput> order = new ArrayList<>();
    private RoleAssignmentFilterInput filter;

    private RoleAssignmentListOptions() {}

    /** Creates options with no order and no filter. */
    public static RoleAssignmentListOptions create() {
        return new RoleAssignmentListOptions();
    }

    /** Adds to the order of the returned role assignments; may be called repeatedly. */
    public RoleAssignmentListOptions order(RoleAssignmentOrderInput... input) {
        order.addAll(List.of(input));
        return this;
    }

    /** Sets the filter of the returned role assignments. */
    public RoleAssignmentListOptions filter(RoleAssignmentFilterInput input) {
        this.filter = input;
        return this;
    }

    /** The configured order; empty when none. */
    public List<RoleAssignmentOrderInput> getOrder() {
        return List.copyOf(order);
    }

    /** The configured filter, or {@code null}. */
    public RoleAssignmentFilterInput getFilter() {
        return filter;
    }
}
