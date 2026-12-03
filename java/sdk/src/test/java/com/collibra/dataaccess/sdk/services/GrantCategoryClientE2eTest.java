package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.types.GrantCategory;
import com.collibra.dataaccess.sdk.types.GrantCategoryInput;

/** End-to-end test of the grant category lifecycle, mirroring the Go suite. */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class GrantCategoryClientE2eTest {
    private CollibraClient client;
    private GrantCategoryClient grantCategories;

    @BeforeAll
    void setUp() {
        client = E2eSupport.createClient();
        grantCategories = client.grantCategory();
    }

    @AfterAll
    void tearDown() {
        client.close();
    }

    /**
     * Go {@code TestGrantCategory}: its subtests are sequential steps sharing the created category.
     */
    @Test
    void testGrantCategory() {
        // Subtest "Create Grant Category" (the Go test returns when it fails; here the exception does).
        String name = "Test Category " + UUID.randomUUID();
        String description = "Test Category Description";
        String icon = "📁";
        var input = new GrantCategoryInput();
        input.setName(name);
        input.setNamePlural(name + "s");
        input.setDescription(description);
        input.setIcon(icon);
        input.setCanCreate(true);
        input.setCanRequestAccess(true);
        input.setAllowDuplicateNames(false);

        GrantCategory createdGrantCategory = grantCategories.createGrantCategory(input);

        assertThat(createdGrantCategory).isNotNull();
        assertThat(createdGrantCategory.getName()).isEqualTo(name);
        assertThat(createdGrantCategory.getDescription()).isEqualTo(description);
        assertThat(createdGrantCategory.getIcon()).isEqualTo(icon);
        assertThat(createdGrantCategory.getCanCreate()).isTrue();
        assertThat(createdGrantCategory.getAllowDuplicateNames()).isFalse();

        // Subtest "Get Grant Category"
        var retrieved = grantCategories.getGrantCategory(createdGrantCategory.getId());

        assertThat(retrieved).as("Retrieved GrantCategory is nil").isNotNull();
        assertThat(retrieved.getId()).isEqualTo(createdGrantCategory.getId());
        assertThat(retrieved.getName()).isEqualTo(createdGrantCategory.getName());
        assertThat(retrieved.getDescription()).isEqualTo(createdGrantCategory.getDescription());
        assertThat(retrieved.getIcon()).isEqualTo(createdGrantCategory.getIcon());
        assertThat(retrieved.getCanCreate()).isEqualTo(createdGrantCategory.getCanCreate());
        assertThat(retrieved.getAllowDuplicateNames()).isEqualTo(createdGrantCategory.getAllowDuplicateNames());

        // Subtest "Update Grant Category"
        String updatedName = createdGrantCategory.getName() + " Updated";
        String updatedDescription = createdGrantCategory.getDescription() + " Updated";
        var updateInput = new GrantCategoryInput();
        updateInput.setName(updatedName);
        updateInput.setDescription(updatedDescription);

        var updated = grantCategories.updateGrantCategory(createdGrantCategory.getId(), updateInput);

        assertThat(updated).isNotNull();
        assertThat(updated.getId()).isEqualTo(createdGrantCategory.getId());
        assertThat(updated.getName()).isEqualTo(updatedName);
        assertThat(updated.getDescription()).isEqualTo(updatedDescription);
        // Update the created grant category for the subsequent steps.
        createdGrantCategory = updated;

        // Subtest "List Grant Categories"
        var all = grantCategories.listGrantCategories();

        assertThat(all).isNotEmpty();
        String expectedName = createdGrantCategory.getName();
        assertThat(all)
                .extracting(GrantCategory::getName)
                .as("Created grant category not found in list by name %s", expectedName)
                .contains(expectedName);

        // Subtest "Delete Grant Category"
        String id = createdGrantCategory.getId();
        grantCategories.deleteGrantCategory(id);

        // Verify that the grant category is actually deleted.
        assertThatThrownBy(() -> grantCategories.getGrantCategory(id))
                .as("Expected an error when getting a deleted grant category")
                .isInstanceOf(RuntimeException.class);
    }
}
