package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.types.RoleAssignmentFilterInput;
import com.collibra.dataaccess.sdk.types.RoleAssignmentOrderInput;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.UserOrderByInput;

class RoleAssignmentListOptionsTest {
    @Test
    void orderAppendsAndFilterReplaces() {
        var first = new RoleAssignmentOrderInput();
        first.setUserName(Sort.Asc);
        var second = new RoleAssignmentOrderInput();
        second.setRoleName(Sort.Desc);
        var filterA = new RoleAssignmentFilterInput();
        var filterB = new RoleAssignmentFilterInput();

        var options = RoleAssignmentListOptions.create()
                .order(first)
                .order(second)
                .filter(filterA)
                .filter(filterB);

        assertThat(options.getOrder()).containsExactly(first, second);
        assertThat(options.getFilter()).isSameAs(filterB);
    }

    @Test
    void defaultsAreEmpty() {
        assertThat(RoleAssignmentListOptions.create().getOrder()).isEmpty();
        assertThat(RoleAssignmentListOptions.create().getFilter()).isNull();
        assertThat(UserListOptions.create().getOrder()).isEmpty();
        assertThat(UserListOptions.create().getFilter()).isNull();
    }

    @Test
    void userOrderAppends() {
        var a = new UserOrderByInput();
        a.setName(Sort.Asc);
        var b = new UserOrderByInput();
        b.setEmail(Sort.Desc);

        assertThat(UserListOptions.create().order(a).order(b).getOrder()).containsExactly(a, b);
    }
}
