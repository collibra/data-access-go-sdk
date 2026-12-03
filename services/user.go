package services

import (
	"context"
	"fmt"
	"iter"

	"github.com/Khan/genqlient/graphql"

	"github.com/collibra/data-access-go-sdk/internal"
	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/collibra/data-access-go-sdk/types"
)

type UserClient struct {
	client graphql.Client
}

func NewUserClient(client graphql.Client) *UserClient {
	return &UserClient{
		client: client,
	}
}

func (c *UserClient) GetCurrentUser(ctx context.Context) (*types.User, error) {
	result, err := schema.CurrentUser(ctx, c.client)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	return &result.CurrentUser.User, nil
}

// GetUser returns the user with the given ID.
// Returns a User if the user is found, otherwise returns an error.
func (c *UserClient) GetUser(ctx context.Context, id string) (*types.User, error) {
	result, err := schema.GetUser(ctx, c.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch r := result.User.(type) {
	case *schema.GetUserUser:
		return &r.User, nil
	case *schema.GetUserUserNotFoundError:
		return nil, types.NewErrNotFound(id, r.Typename, r.Message)
	case *schema.GetUserUserPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("getUser", r.Message)
	case *schema.GetUserUserInvalidInputError:
		return nil, types.NewErrInvalidInput(r.Message)
	default:
		return nil, types.NewErrClient(fmt.Errorf("unexpected result type: %T", r))
	}
}

// GetUserByEmail Get a user by their email address.
// Returns a User if user is found, otherwise returns an error.
func (c *UserClient) GetUserByEmail(ctx context.Context, email string) (*types.User, error) {
	result, err := schema.GetUserByEmail(ctx, c.client, email)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	if result.UserByEmail == nil {
		return nil, types.NewErrNotFound(email, new("user"), "No user found for the given email address.")
	}

	switch user := (*result.UserByEmail).(type) {
	case *schema.GetUserByEmailUserByEmailUser:
		return &user.User, nil
	case *schema.GetUserByEmailUserByEmailNotFoundError:
		return nil, types.NewErrNotFound(email, user.Typename, user.Message)
	case *schema.GetUserByEmailUserByEmailPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("getUserByEmail", user.Message)
	default:
		return nil, types.NewErrClient(fmt.Errorf("unexpected result type: %T", user))
	}
}

// CreateUser creates a new user in Collibra Data Access
// Returns a User if user is created successfully, otherwise returns an error.
func (c *UserClient) CreateUser(ctx context.Context, userInput types.UserInput) (*types.User, error) {
	result, err := schema.CreateUser(ctx, c.client, userInput)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch user := result.CreateUser.(type) {
	case *schema.CreateUserCreateUser:
		return &user.User, nil
	case *schema.CreateUserCreateUserPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("createUser", user.Message)
	case *schema.CreateUserCreateUserNotFoundError:
		return nil, types.NewErrNotFound("", user.Typename, user.Message)
	default:
		return nil, types.NewErrClient(fmt.Errorf("unexpected result type: %T", user))
	}
}

// UpdateUser updates an existing user in Collibra Data Access
// Returns a User if user is updated successfully, otherwise returns an error.
func (c *UserClient) UpdateUser(ctx context.Context, id string, userInput types.UserInput) (*types.User, error) {
	result, err := schema.UpdateUser(ctx, c.client, id, userInput)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch user := result.UpdateUser.(type) {
	case *schema.UpdateUserUpdateUser:
		return &user.User, nil
	case *schema.UpdateUserUpdateUserNotFoundError:
		return nil, types.NewErrNotFound(id, user.Typename, user.Message)
	case *schema.UpdateUserUpdateUserPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("updateUser", user.Message)
	default:
		return nil, types.NewErrClient(fmt.Errorf("unexpected result type: %T", user))
	}
}

type UserListOptions struct {
	order  []types.UserOrderByInput
	filter *types.UserFilterInput
}

// WithUserListOrder sets the order of the returned Users in the ListUsers call
func WithUserListOrder(input ...types.UserOrderByInput) func(options *UserListOptions) {
	return func(options *UserListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithUserListFilter sets the filter of the returned Users in the ListUsers call
func WithUserListFilter(input *types.UserFilterInput) func(options *UserListOptions) {
	return func(options *UserListOptions) {
		options.filter = input
	}
}

// ListUsers returns a list of Users
// The order of the list can be specified with WithUserListOrder
// A filter can be specified with WithUserListFilter
// An iterator is returned that can be used to receive the list of Users
// To close the iterator ensure to cancel the context
func (c *UserClient) ListUsers(ctx context.Context, ops ...func(options *UserListOptions)) iter.Seq2[*types.User, error] { //nolint:dupl
	options := applyOptions(ops)

	return internal.PaginationExecutor(ctx, c.listUsersLoader(&options, internal.DefaultPageSize), userEdge)
}

// ListUsersPage returns a single page of Users, starting after the given cursor.
// Pass a nil cursor to fetch the first page and the returned NextCursor to fetch the next one.
// If limit is not positive, a default page size is used.
// The server caps the page size (currently at 150), so a page may hold fewer than limit items.
// Use NextCursor, not the number of items, to detect the last page.
// The same options as ListUsers are supported.
func (c *UserClient) ListUsersPage(ctx context.Context, after *string, limit int, ops ...func(options *UserListOptions)) (types.Page[types.User], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, after, c.listUsersLoader(&options, internal.PageSize(limit)), userEdge) //nolint:wrapcheck
}

func (c *UserClient) listUsersLoader(options *UserListOptions, limit int) func(ctx context.Context, cursor *string) (*types.PageInfo, []types.UserConnectionEdgesUserEdge, error) { //nolint:dupl
	return func(ctx context.Context, cursor *string) (*types.PageInfo, []types.UserConnectionEdgesUserEdge, error) {
		output, err := schema.ListUsers(ctx, c.client, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := (output.Users).(type) {
		case *schema.ListUsersUsersUserConnection:
			return &response.PageInfo.PageInfo, response.Edges, nil
		case *schema.ListUsersUsersInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		case *schema.ListUsersUsersNotFoundError:
			return nil, nil, types.NewErrNotFound("", response.Typename, response.Message)
		case *schema.ListUsersUsersPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("listUsers", response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T'", response)
		}
	}
}

func userEdge(edge *types.UserConnectionEdgesUserEdge) (*string, *schema.User, error) {
	cursor := edge.Cursor
	if edge.Node == nil {
		return cursor, nil, nil
	}

	return cursor, &edge.Node.User, nil
}
