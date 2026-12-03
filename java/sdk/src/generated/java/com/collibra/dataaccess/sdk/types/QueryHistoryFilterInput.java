package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Narrows the statements returned. Every field that is set must hold (AND); the values of a list are
 * alternatives (OR). An omitted or empty list does not restrict.
 */
@Generated
public class QueryHistoryFilterInput {
  /**
   * Statements that ran in any of these data sources.
   */
  private List<String> dataSources;

  /**
   * Statements that accessed this data object. With includeDescendants it also counts what was accessed
   * below the object, which requires startedAfter. A data object that is the root of a system asset has
   * no usage of its own, so it only matches with includeDescendants. Objects above a system asset match
   * the usage of the assets below them, and only with includeDescendants.
   */
  private String dataObject;

  /**
   * Whether dataObject also matches the objects below it. Without it only the object itself matches.
   */
  private boolean includeDescendants = true;

  /**
   * Statements run by any account of these users, deleted accounts included.
   */
  private List<String> users;

  /**
   * Statements run by any of these accounts.
   */
  private List<String> accounts;

  /**
   * Statements with any of these actions on an accessed object.
   */
  private List<ActionType> actions;

  /**
   * Statements that started at or after this time (inclusive).
   */
  private Instant startedAfter;

  /**
   * Statements that started before this time (exclusive).
   */
  private Instant startedBefore;

  /**
   * Statements whose query text contains this text, ignoring case. At most 256 characters, with a run of at least 3 letters or digits. Requires startedAfter.
   * The text searched is whatever the harvest stored: the statement as written at the Text detail level, its normalised form (with literals replaced) at Shape, and nothing at Counts.
   */
  private String search;

  public QueryHistoryFilterInput() {
  }

  public QueryHistoryFilterInput(List<String> dataSources, String dataObject,
      boolean includeDescendants, List<String> users, List<String> accounts,
      List<ActionType> actions, Instant startedAfter, Instant startedBefore, String search) {
    this.dataSources = dataSources;
    this.dataObject = dataObject;
    this.includeDescendants = includeDescendants;
    this.users = users;
    this.accounts = accounts;
    this.actions = actions;
    this.startedAfter = startedAfter;
    this.startedBefore = startedBefore;
    this.search = search;
  }

  /**
   * Statements that ran in any of these data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Statements that accessed this data object. With includeDescendants it also counts what was accessed
   * below the object, which requires startedAfter. A data object that is the root of a system asset has
   * no usage of its own, so it only matches with includeDescendants. Objects above a system asset match
   * the usage of the assets below them, and only with includeDescendants.
   */
  public String getDataObject() {
    return dataObject;
  }

  public void setDataObject(String dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * Whether dataObject also matches the objects below it. Without it only the object itself matches.
   */
  public boolean getIncludeDescendants() {
    return includeDescendants;
  }

  public void setIncludeDescendants(boolean includeDescendants) {
    this.includeDescendants = includeDescendants;
  }

  /**
   * Statements run by any account of these users, deleted accounts included.
   */
  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  /**
   * Statements run by any of these accounts.
   */
  public List<String> getAccounts() {
    return accounts;
  }

  public void setAccounts(List<String> accounts) {
    this.accounts = accounts;
  }

  /**
   * Statements with any of these actions on an accessed object.
   */
  public List<ActionType> getActions() {
    return actions;
  }

  public void setActions(List<ActionType> actions) {
    this.actions = actions;
  }

  /**
   * Statements that started at or after this time (inclusive).
   */
  public Instant getStartedAfter() {
    return startedAfter;
  }

  public void setStartedAfter(Instant startedAfter) {
    this.startedAfter = startedAfter;
  }

  /**
   * Statements that started before this time (exclusive).
   */
  public Instant getStartedBefore() {
    return startedBefore;
  }

  public void setStartedBefore(Instant startedBefore) {
    this.startedBefore = startedBefore;
  }

  /**
   * Statements whose query text contains this text, ignoring case. At most 256 characters, with a run of at least 3 letters or digits. Requires startedAfter.
   * The text searched is whatever the harvest stored: the statement as written at the Text detail level, its normalised form (with literals replaced) at Shape, and nothing at Counts.
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  @Override
  public String toString() {
    return "QueryHistoryFilterInput{dataSources='" + dataSources + "', dataObject='" + dataObject + "', includeDescendants='" + includeDescendants + "', users='" + users + "', accounts='" + accounts + "', actions='" + actions + "', startedAfter='" + startedAfter + "', startedBefore='" + startedBefore + "', search='" + search + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryFilterInput that = (QueryHistoryFilterInput) o;
    return Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(dataObject, that.dataObject) &&
        includeDescendants == that.includeDescendants &&
        Objects.equals(users, that.users) &&
        Objects.equals(accounts, that.accounts) &&
        Objects.equals(actions, that.actions) &&
        Objects.equals(startedAfter, that.startedAfter) &&
        Objects.equals(startedBefore, that.startedBefore) &&
        Objects.equals(search, that.search);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSources, dataObject, includeDescendants, users, accounts, actions, startedAfter, startedBefore, search);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Statements that ran in any of these data sources.
     */
    private List<String> dataSources;

    /**
     * Statements that accessed this data object. With includeDescendants it also counts what was accessed
     * below the object, which requires startedAfter. A data object that is the root of a system asset has
     * no usage of its own, so it only matches with includeDescendants. Objects above a system asset match
     * the usage of the assets below them, and only with includeDescendants.
     */
    private String dataObject;

    /**
     * Whether dataObject also matches the objects below it. Without it only the object itself matches.
     */
    private boolean includeDescendants = true;

    /**
     * Statements run by any account of these users, deleted accounts included.
     */
    private List<String> users;

    /**
     * Statements run by any of these accounts.
     */
    private List<String> accounts;

    /**
     * Statements with any of these actions on an accessed object.
     */
    private List<ActionType> actions;

    /**
     * Statements that started at or after this time (inclusive).
     */
    private Instant startedAfter;

    /**
     * Statements that started before this time (exclusive).
     */
    private Instant startedBefore;

    /**
     * Statements whose query text contains this text, ignoring case. At most 256 characters, with a run of at least 3 letters or digits. Requires startedAfter.
     * The text searched is whatever the harvest stored: the statement as written at the Text detail level, its normalised form (with literals replaced) at Shape, and nothing at Counts.
     */
    private String search;

    public QueryHistoryFilterInput build() {
      QueryHistoryFilterInput result = new QueryHistoryFilterInput();
      result.dataSources = this.dataSources;
      result.dataObject = this.dataObject;
      result.includeDescendants = this.includeDescendants;
      result.users = this.users;
      result.accounts = this.accounts;
      result.actions = this.actions;
      result.startedAfter = this.startedAfter;
      result.startedBefore = this.startedBefore;
      result.search = this.search;
      return result;
    }

    /**
     * Statements that ran in any of these data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Statements that accessed this data object. With includeDescendants it also counts what was accessed
     * below the object, which requires startedAfter. A data object that is the root of a system asset has
     * no usage of its own, so it only matches with includeDescendants. Objects above a system asset match
     * the usage of the assets below them, and only with includeDescendants.
     */
    public Builder dataObject(String dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * Whether dataObject also matches the objects below it. Without it only the object itself matches.
     */
    public Builder includeDescendants(boolean includeDescendants) {
      this.includeDescendants = includeDescendants;
      return this;
    }

    /**
     * Statements run by any account of these users, deleted accounts included.
     */
    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    /**
     * Statements run by any of these accounts.
     */
    public Builder accounts(List<String> accounts) {
      this.accounts = accounts;
      return this;
    }

    /**
     * Statements with any of these actions on an accessed object.
     */
    public Builder actions(List<ActionType> actions) {
      this.actions = actions;
      return this;
    }

    /**
     * Statements that started at or after this time (inclusive).
     */
    public Builder startedAfter(Instant startedAfter) {
      this.startedAfter = startedAfter;
      return this;
    }

    /**
     * Statements that started before this time (exclusive).
     */
    public Builder startedBefore(Instant startedBefore) {
      this.startedBefore = startedBefore;
      return this;
    }

    /**
     * Statements whose query text contains this text, ignoring case. At most 256 characters, with a run of at least 3 letters or digits. Requires startedAfter.
     * The text searched is whatever the harvest stored: the statement as written at the Text detail level, its normalised form (with literals replaced) at Shape, and nothing at Counts.
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }
  }
}
