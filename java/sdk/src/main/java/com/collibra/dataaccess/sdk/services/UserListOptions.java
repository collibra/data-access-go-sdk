package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.List;

import com.collibra.dataaccess.sdk.types.UserFilterInput;
import com.collibra.dataaccess.sdk.types.UserOrderByInput;

/** Options of {@link UserClient#listUsers(UserListOptions)}. */
public final class UserListOptions {
    private final List<UserOrderByInput> order = new ArrayList<>();
    private UserFilterInput filter;

    private UserListOptions() {}

    /** Creates options with no order and no filter. */
    public static UserListOptions create() {
        return new UserListOptions();
    }

    /** Adds to the order of the returned users; may be called repeatedly. */
    public UserListOptions order(UserOrderByInput... input) {
        order.addAll(List.of(input));
        return this;
    }

    /** Sets the filter of the returned users. */
    public UserListOptions filter(UserFilterInput input) {
        this.filter = input;
        return this;
    }

    /** The configured order; empty when none. */
    public List<UserOrderByInput> getOrder() {
        return List.copyOf(order);
    }

    /** The configured filter, or {@code null}. */
    public UserFilterInput getFilter() {
        return filter;
    }
}
