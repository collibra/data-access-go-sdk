package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserFilterInput;
import com.collibra.dataaccess.sdk.types.UserInput;
import com.collibra.dataaccess.sdk.types.UserOrderByInput;
import com.collibra.dataaccess.sdk.types.UserType;

/** End-to-end tests of the user client, mirroring the Go suite. */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class UserClientE2eTest {
    private CollibraClient client;
    private UserClient users;

    @BeforeAll
    void setUp() {
        client = E2eSupport.createClient();
        users = client.user();
    }

    @AfterAll
    void tearDown() {
        client.close();
    }

    private static UserInput newUserInput(String uuid) {
        return UserInput.newBuilder()
                .name("SDK Automated Test User " + uuid)
                .email("sdk_automated_test_user_" + uuid + "@collibra.com")
                .type(UserType.Human)
                .build();
    }

    @Test
    void testGetCurrentUser() {
        // Test assumes we are authenticated as the Admin user.
        var user = users.getCurrentUser();

        assertThat(user).isNotNull();
        assertThat(user.getId()).isNotEmpty();
        assertThat(user.getName()).isEqualTo("Data Access Go SDK");
        assertThat(user.getEmail()).isNotNull();
        assertThat(user.getType()).isEqualTo(UserType.Human);
    }

    /** Go {@code TestUsers}: its subtests are sequential steps sharing the created user. */
    @Test
    void testUsers() {
        // Subtest "Create a New User"
        User createdUser = users.createUser(newUserInput(UUID.randomUUID().toString()));
        assertThat(createdUser).isNotNull();

        // Subtest "Get User" (Go skips when the created user id is empty)
        Assumptions.assumeTrue(
                createdUser.getId() != null && !createdUser.getId().isEmpty(),
                "Created user ID is empty, cannot proceed with GetUser test");
        var userData = users.getUser(createdUser.getId());
        assertThat(userData.getId()).isEqualTo(createdUser.getId());
        assertThat(userData.getName()).isEqualTo(createdUser.getName());
        assertThat(userData.getEmail()).isEqualTo(createdUser.getEmail());
        assertThat(userData.getType()).isEqualTo(createdUser.getType());

        // Subtest "Get User By Email" (Go skips when the created user email is nil)
        Assumptions.assumeTrue(
                createdUser.getEmail() != null, "Created user email is nil, cannot proceed with GetUserByEmail test");
        var byEmail = users.getUserByEmail(createdUser.getEmail());
        assertThat(byEmail.getId()).isEqualTo(createdUser.getId());
        assertThat(byEmail.getName()).isEqualTo(createdUser.getName());
        assertThat(byEmail.getEmail()).isEqualTo(createdUser.getEmail());
        assertThat(byEmail.getType()).isEqualTo(createdUser.getType());

        // Subtest "Update User"
        String newName = "Updated User Name";
        users.updateUser(
                createdUser.getId(), UserInput.newBuilder().name(newName).build());
        var afterUpdate = users.getUser(createdUser.getId());
        assertThat(afterUpdate.getName()).isEqualTo(newName);

        // Subtest "Error should be reported for duplicate email on user creation"
        var duplicate = UserInput.newBuilder()
                .name("SDK Automated Test User " + UUID.randomUUID())
                .email(createdUser.getEmail())
                .type(UserType.Human)
                .build();
        // The Go test has a TODO to add a message check once the general error message is improved.
        assertThatThrownBy(() -> users.createUser(duplicate)).isInstanceOf(DataAccessException.class);
    }

    @Test
    void testGetNonExistentUser() {
        assertThatThrownBy(() -> users.getUser("nonexistent_user"))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("Requested user not found");
    }

    @Test
    void testGetNonExistentUserByEmail() {
        assertThatThrownBy(() -> users.getUserByEmail("Idonotexists@ghjghjg.com"))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("Requested user not found");
    }

    @Test
    void testUpdateNonExistentUser() {
        assertThatThrownBy(() -> users.updateUser(
                        "doesnot matter",
                        UserInput.newBuilder().name("Updated User Name").build()))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("unexpected result type");
    }

    @Test
    void testListUsers() {
        String uuid = UUID.randomUUID().toString();
        User created = users.createUser(newUserInput(uuid));
        assertThat(created).isNotNull();

        // List Users Without Filters
        List<String> listedIds = users.listUsers().map(User::getId).toList();
        assertThat(listedIds).isNotEmpty().contains(created.getId());

        // List Users With Search Filter
        var search = new UserFilterInput();
        search.setSearch(uuid);
        List<User> found =
                users.listUsers(UserListOptions.create().filter(search)).toList();
        assertThat(found).hasSize(1);
        assertThat(found.get(0).getId()).isEqualTo(created.getId());
        assertThat(found.get(0).getName()).isEqualTo("SDK Automated Test User " + uuid);

        // List Users With Type Filter and Name Asc Order
        var type = new UserFilterInput();
        type.setType(UserType.Human);
        var nameAsc = new UserOrderByInput();
        nameAsc.setName(Sort.Asc);
        List<User> humans = users.listUsers(
                        UserListOptions.create().filter(type).order(nameAsc))
                .toList();
        List<String> names = new ArrayList<>();
        boolean foundCreated = false;
        for (User user : humans) {
            assertThat(user.getType()).isEqualTo(UserType.Human);
            names.add(user.getName());
            foundCreated |= user.getId().equals(created.getId());
        }
        assertThat(foundCreated)
                .as("Created user should be present in the filtered list")
                .isTrue();
        assertThat(names)
                .as("Names should be sorted in ascending order (case-insensitive)")
                .isSortedAccordingTo(Comparator.comparing(String::toLowerCase));
    }
}
