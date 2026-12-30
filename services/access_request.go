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

type AccessRequestClient struct {
	client graphql.Client
}

func NewAccessRequestClient(client graphql.Client) *AccessRequestClient {
	return &AccessRequestClient{
		client: client,
	}
}

// CreateAccessRequest creates a new AccessRequest.
// The newly created AccessRequest is returned if successful.
// Otherwise, an error is returned.
func (a *AccessRequestClient) CreateAccessRequest(ctx context.Context, input types.AccessRequestInput) (*types.AccessRequest, error) {
	result, err := schema.CreateAccessRequest(ctx, a.client, input)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.CreateAccessRequest.(type) {
	case *schema.CreateAccessRequestCreateAccessRequest:
		return &response.AccessRequest, nil
	case *schema.CreateAccessRequestCreateAccessRequestPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("createAccessRequest", response.Message)
	case *schema.CreateAccessRequestCreateAccessRequestNotFoundError:
		return nil, types.NewErrNotFound("", response.Typename, response.Message)
	case *schema.CreateAccessRequestCreateAccessRequestInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", result.CreateAccessRequest)
	}
}

// GetAccessRequest returns the access request with the given ID, with its creator and implementation assignees.
// It returns types.ErrNotFound for an unknown ID and types.ErrPermissionDenied when the caller may not read it.
// ImplementationAssignees can contain nil entries.
func (a *AccessRequestClient) GetAccessRequest(ctx context.Context, id string) (*types.AccessRequestDetails, error) {
	result, err := schema.GetAccessRequest(ctx, a.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.AccessRequest.(type) {
	case *schema.GetAccessRequestAccessRequest:
		return &response.AccessRequestDetails, nil
	case *schema.GetAccessRequestAccessRequestNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.GetAccessRequestAccessRequestPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("getAccessRequest", response.Message)
	case *schema.GetAccessRequestAccessRequestInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

type AccessRequestListOptions struct {
	order  []types.AccessRequestOrderByInput
	filter *types.AccessRequestFilterInput
}

// WithAccessRequestListOrder sets the order of the access requests returned by ListAccessRequests.
func WithAccessRequestListOrder(input ...types.AccessRequestOrderByInput) func(options *AccessRequestListOptions) {
	return func(options *AccessRequestListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithAccessRequestListFilter sets the filter of the access requests returned by ListAccessRequests.
func WithAccessRequestListFilter(input *types.AccessRequestFilterInput) func(options *AccessRequestListOptions) {
	return func(options *AccessRequestListOptions) {
		options.filter = input
	}
}

// ListAccessRequests returns the access requests the caller may read.
// Use WithAccessRequestListFilter and WithAccessRequestListOrder to narrow and order them.
// To close the iterator ensure to cancel the context.
func (a *AccessRequestClient) ListAccessRequests(ctx context.Context, ops ...func(options *AccessRequestListOptions)) iter.Seq2[*types.AccessRequestDetails, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessRequestDetails], error) {
		return a.ListAccessRequestsPage(ctx, request, ops...)
	})
}

// ListAccessRequestsPage returns one page of the access requests listed by ListAccessRequests.
func (a *AccessRequestClient) ListAccessRequestsPage(ctx context.Context, request types.PageRequest, ops ...func(options *AccessRequestListOptions)) (types.Page[types.AccessRequestDetails], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.listAccessRequestsLoader(&options), accessRequestEdge)
}

func (a *AccessRequestClient) listAccessRequestsLoader(options *AccessRequestListOptions) internal.PageLoader[types.ListAccessRequestsAccessRequestsAccessRequestConnectionEdgesAccessRequestEdge] {
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.ListAccessRequestsAccessRequestsAccessRequestConnectionEdgesAccessRequestEdge, error) {
		output, err := schema.ListAccessRequests(ctx, a.client, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := output.AccessRequests.(type) {
		case *schema.ListAccessRequestsAccessRequestsAccessRequestConnection:
			return &response.PageInfo.PageInfo, response.Edges, nil
		case *schema.ListAccessRequestsAccessRequestsInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		case *schema.ListAccessRequestsAccessRequestsNotFoundError:
			return nil, nil, types.NewErrNotFound("", response.Typename, response.Message)
		case *schema.ListAccessRequestsAccessRequestsPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("listAccessRequests", response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
		}
	}
}

func accessRequestEdge(edge *types.ListAccessRequestsAccessRequestsAccessRequestConnectionEdgesAccessRequestEdge) (*string, *schema.AccessRequestDetails, error) {
	if edge.Node == nil {
		return edge.Cursor, nil, nil
	}

	return edge.Cursor, &edge.Node.AccessRequestDetails, nil
}

type AccessRequestWhatListOptions struct {
	filter *types.AccessRequestWhatItemFilterByInput
}

// WithAccessRequestWhatListFilter sets the filter of the WHAT items returned by GetAccessRequestWhatList.
func WithAccessRequestWhatListFilter(input *types.AccessRequestWhatItemFilterByInput) func(options *AccessRequestWhatListOptions) {
	return func(options *AccessRequestWhatListOptions) {
		options.filter = input
	}
}

// GetAccessRequestWhatList returns what the access request asks for: data objects with their permissions and access controls, each with its outcome.
// The order cannot be changed.
// AccessRequestWhatItem.AccessControl is a pointer to an interface, and nil for a data object item. Check for nil first, then use
// switch ac := (*item.AccessControl).(type). It holds a *types.AccessRequestWhatItemAccessControl, or an error type with the server's
// message, such as *types.AccessRequestWhatItemAccessControlPermissionDeniedError, when that access control cannot be read.
// To close the iterator ensure to cancel the context.
func (a *AccessRequestClient) GetAccessRequestWhatList(ctx context.Context, id string, ops ...func(options *AccessRequestWhatListOptions)) iter.Seq2[*types.AccessRequestWhatItem, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessRequestWhatItem], error) {
		return a.GetAccessRequestWhatListPage(ctx, id, request, ops...)
	})
}

// GetAccessRequestWhatListPage returns one page of the WHAT items listed by GetAccessRequestWhatList.
// See there for the AccessControl union of an item.
func (a *AccessRequestClient) GetAccessRequestWhatListPage(ctx context.Context, id string, request types.PageRequest, ops ...func(options *AccessRequestWhatListOptions)) (types.Page[types.AccessRequestWhatItem], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.whatListLoader(id, &options), whatItemEdge)
}

func (a *AccessRequestClient) whatListLoader(id string, options *AccessRequestWhatListOptions) internal.PageLoader[types.GetAccessRequestWhatListAccessRequestWhatListAccessRequestWhatItemConnectionEdgesAccessRequestWhatItemEdge] { //nolint:dupl
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.GetAccessRequestWhatListAccessRequestWhatListAccessRequestWhatItemConnectionEdgesAccessRequestWhatItemEdge, error) {
		output, err := schema.GetAccessRequestWhatList(ctx, a.client, id, cursor, new(limit), options.filter)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := output.AccessRequest.(type) {
		case *schema.GetAccessRequestWhatListAccessRequest:
			return whatListConnection(id, response.WhatList)
		case *schema.GetAccessRequestWhatListAccessRequestNotFoundError:
			return nil, nil, types.NewErrNotFound(id, response.Typename, response.Message)
		case *schema.GetAccessRequestWhatListAccessRequestPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getAccessRequestWhatList", response.Message)
		case *schema.GetAccessRequestWhatListAccessRequestInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
		}
	}
}

func whatListConnection(id string, list schema.GetAccessRequestWhatListAccessRequestWhatListAccessRequestWhatItemConnectionResult) (*types.PageInfo, []types.GetAccessRequestWhatListAccessRequestWhatListAccessRequestWhatItemConnectionEdgesAccessRequestWhatItemEdge, error) {
	switch response := list.(type) {
	case *schema.GetAccessRequestWhatListAccessRequestWhatListAccessRequestWhatItemConnection:
		return &response.PageInfo.PageInfo, response.Edges, nil
	case *schema.GetAccessRequestWhatListAccessRequestWhatListNotFoundError:
		return nil, nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.GetAccessRequestWhatListAccessRequestWhatListPermissionDeniedError:
		return nil, nil, types.NewErrPermissionDenied("getAccessRequestWhatList", response.Message)
	case *schema.GetAccessRequestWhatListAccessRequestWhatListInvalidInputError:
		return nil, nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

func whatItemEdge(edge *types.GetAccessRequestWhatListAccessRequestWhatListAccessRequestWhatItemConnectionEdgesAccessRequestWhatItemEdge) (*string, *schema.AccessRequestWhatItem, error) {
	if edge.Node == nil {
		return edge.Cursor, nil, nil
	}

	return edge.Cursor, &edge.Node.AccessRequestWhatItem, nil
}

type AccessRequestUserListOptions struct {
	search *string
}

// WithAccessRequestUserListSearch narrows the beneficiary users returned by GetAccessRequestUserList.
func WithAccessRequestUserListSearch(search string) func(options *AccessRequestUserListOptions) {
	return func(options *AccessRequestUserListOptions) {
		options.search = &search
	}
}

// GetAccessRequestUserList returns the beneficiary users of the access request, always ordered by name.
// To close the iterator ensure to cancel the context.
func (a *AccessRequestClient) GetAccessRequestUserList(ctx context.Context, id string, ops ...func(options *AccessRequestUserListOptions)) iter.Seq2[*types.User, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.User], error) {
		return a.GetAccessRequestUserListPage(ctx, id, request, ops...)
	})
}

// GetAccessRequestUserListPage returns one page of the users listed by GetAccessRequestUserList.
func (a *AccessRequestClient) GetAccessRequestUserListPage(ctx context.Context, id string, request types.PageRequest, ops ...func(options *AccessRequestUserListOptions)) (types.Page[types.User], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.userListLoader(id, &options), requestUserEdge)
}

func (a *AccessRequestClient) userListLoader(id string, options *AccessRequestUserListOptions) internal.PageLoader[types.GetAccessRequestUserListAccessRequestUserListUserConnectionEdgesUserEdge] { //nolint:dupl
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.GetAccessRequestUserListAccessRequestUserListUserConnectionEdgesUserEdge, error) {
		output, err := schema.GetAccessRequestUserList(ctx, a.client, id, cursor, new(limit), options.search)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := output.AccessRequest.(type) {
		case *schema.GetAccessRequestUserListAccessRequest:
			return userListConnection(id, response.UserList)
		case *schema.GetAccessRequestUserListAccessRequestNotFoundError:
			return nil, nil, types.NewErrNotFound(id, response.Typename, response.Message)
		case *schema.GetAccessRequestUserListAccessRequestPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getAccessRequestUserList", response.Message)
		case *schema.GetAccessRequestUserListAccessRequestInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
		}
	}
}

func userListConnection(id string, list schema.GetAccessRequestUserListAccessRequestUserListUserConnectionResult) (*types.PageInfo, []types.GetAccessRequestUserListAccessRequestUserListUserConnectionEdgesUserEdge, error) {
	switch response := list.(type) {
	case *schema.GetAccessRequestUserListAccessRequestUserListUserConnection:
		return &response.PageInfo.PageInfo, response.Edges, nil
	case *schema.GetAccessRequestUserListAccessRequestUserListNotFoundError:
		return nil, nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.GetAccessRequestUserListAccessRequestUserListPermissionDeniedError:
		return nil, nil, types.NewErrPermissionDenied("getAccessRequestUserList", response.Message)
	case *schema.GetAccessRequestUserListAccessRequestUserListInvalidInputError:
		return nil, nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

func requestUserEdge(edge *types.GetAccessRequestUserListAccessRequestUserListUserConnectionEdgesUserEdge) (*string, *schema.User, error) {
	if edge.Node == nil {
		return edge.Cursor, nil, nil
	}

	return edge.Cursor, &edge.Node.User, nil
}

type AccessRequestAccessControlListOptions struct {
	search *string
	filter *types.AccessRequestAccessControlListFilterInput
}

// WithAccessRequestAccessControlListSearch narrows the beneficiary access controls returned by GetAccessRequestAccessControlList.
func WithAccessRequestAccessControlListSearch(search string) func(options *AccessRequestAccessControlListOptions) {
	return func(options *AccessRequestAccessControlListOptions) {
		options.search = &search
	}
}

// WithAccessRequestAccessControlListFilter sets the filter, for example the actions, of GetAccessRequestAccessControlList.
func WithAccessRequestAccessControlListFilter(input *types.AccessRequestAccessControlListFilterInput) func(options *AccessRequestAccessControlListOptions) {
	return func(options *AccessRequestAccessControlListOptions) {
		options.filter = input
	}
}

// GetAccessRequestAccessControlList returns the beneficiary groups and access controls of the access request, always ordered by name.
// To close the iterator ensure to cancel the context.
func (a *AccessRequestClient) GetAccessRequestAccessControlList(ctx context.Context, id string, ops ...func(options *AccessRequestAccessControlListOptions)) iter.Seq2[*types.AccessControlSummary, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessControlSummary], error) {
		return a.GetAccessRequestAccessControlListPage(ctx, id, request, ops...)
	})
}

// GetAccessRequestAccessControlListPage returns one page of the access controls listed by GetAccessRequestAccessControlList.
func (a *AccessRequestClient) GetAccessRequestAccessControlListPage(ctx context.Context, id string, request types.PageRequest, ops ...func(options *AccessRequestAccessControlListOptions)) (types.Page[types.AccessControlSummary], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.accessControlListLoader(id, &options), requestAccessControlEdge)
}

func (a *AccessRequestClient) accessControlListLoader(id string, options *AccessRequestAccessControlListOptions) internal.PageLoader[types.GetAccessRequestAccessControlListAccessRequestAccessControlListAccessControlConnectionEdgesAccessControlEdge] {
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.GetAccessRequestAccessControlListAccessRequestAccessControlListAccessControlConnectionEdgesAccessControlEdge, error) {
		output, err := schema.GetAccessRequestAccessControlList(ctx, a.client, id, cursor, new(limit), options.search, options.filter)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := output.AccessRequest.(type) {
		case *schema.GetAccessRequestAccessControlListAccessRequest:
			return accessControlListConnection(id, response.AccessControlList)
		case *schema.GetAccessRequestAccessControlListAccessRequestNotFoundError:
			return nil, nil, types.NewErrNotFound(id, response.Typename, response.Message)
		case *schema.GetAccessRequestAccessControlListAccessRequestPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getAccessRequestAccessControlList", response.Message)
		case *schema.GetAccessRequestAccessControlListAccessRequestInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
		}
	}
}

func accessControlListConnection(id string, list schema.GetAccessRequestAccessControlListAccessRequestAccessControlListAccessControlConnectionResult) (*types.PageInfo, []types.GetAccessRequestAccessControlListAccessRequestAccessControlListAccessControlConnectionEdgesAccessControlEdge, error) {
	switch response := list.(type) {
	case *schema.GetAccessRequestAccessControlListAccessRequestAccessControlListAccessControlConnection:
		return &response.PageInfo.PageInfo, response.Edges, nil
	case *schema.GetAccessRequestAccessControlListAccessRequestAccessControlListNotFoundError:
		return nil, nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.GetAccessRequestAccessControlListAccessRequestAccessControlListPermissionDeniedError:
		return nil, nil, types.NewErrPermissionDenied("getAccessRequestAccessControlList", response.Message)
	case *schema.GetAccessRequestAccessControlListAccessRequestAccessControlListInvalidInputError:
		return nil, nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

func requestAccessControlEdge(edge *types.GetAccessRequestAccessControlListAccessRequestAccessControlListAccessControlConnectionEdgesAccessControlEdge) (*string, *schema.AccessControlSummary, error) {
	if edge.Node == nil {
		return edge.Cursor, nil, nil
	}

	return edge.Cursor, &edge.Node.AccessControlSummary, nil
}

// GetCurrentPermissions returns the permissions (scope and action, e.g. "access_request" and "cancel") the caller holds on the access request.
// It returns types.ErrNotFound for an unknown ID and types.ErrPermissionDenied when the caller may not read it.
func (a *AccessRequestClient) GetCurrentPermissions(ctx context.Context, id string) ([]types.ApplicationPermission, error) {
	result, err := schema.GetAccessRequestCurrentPermissions(ctx, a.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.AccessRequest.(type) {
	case *schema.GetAccessRequestCurrentPermissionsAccessRequest:
		permissions := make([]types.ApplicationPermission, 0, len(response.CurrentPermissions))
		for i := range response.CurrentPermissions {
			permissions = append(permissions, response.CurrentPermissions[i].ApplicationPermission)
		}

		return permissions, nil
	case *schema.GetAccessRequestCurrentPermissionsAccessRequestNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.GetAccessRequestCurrentPermissionsAccessRequestPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("getAccessRequestCurrentPermissions", response.Message)
	case *schema.GetAccessRequestCurrentPermissionsAccessRequestInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

// CompleteAccessRequestApproval records the decision on the approval step of the access request and returns the updated request.
// Approved moves the request to Implementation; Rejected closes it.
func (a *AccessRequestClient) CompleteAccessRequestApproval(ctx context.Context, id string, decision types.ApprovalDecision) (*types.AccessRequest, error) {
	result, err := schema.CompleteAccessRequestApproval(ctx, a.client, id, decision)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.CompleteAccessRequestApproval.(type) {
	case *schema.CompleteAccessRequestApprovalCompleteAccessRequestApprovalAccessRequest:
		return &response.AccessRequest, nil
	case *schema.CompleteAccessRequestApprovalCompleteAccessRequestApprovalNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.CompleteAccessRequestApprovalCompleteAccessRequestApprovalPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("completeAccessRequestApproval", response.Message)
	case *schema.CompleteAccessRequestApprovalCompleteAccessRequestApprovalInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

// AddWhoToAccessControlFromAccessRequest adds the WHO items to the access control as part of implementing the access request.
// It returns the access control and the access request with its updated status and outcome.
func (a *AccessRequestClient) AddWhoToAccessControlFromAccessRequest(ctx context.Context, accessControlId string, accessRequestId string, toAdd []types.WhoItemInput) (*types.AccessControlFromAccessRequest, error) {
	result, err := schema.AddWhoToAccessControlFromAccessRequest(ctx, a.client, accessControlId, accessRequestId, toAdd)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.AddWhoToAccessControlFromAccessRequest.(type) {
	case *schema.AddWhoToAccessControlFromAccessRequestAddWhoToAccessControlFromAccessRequest:
		return &response.AccessControlFromAccessRequest, nil
	case *schema.AddWhoToAccessControlFromAccessRequestAddWhoToAccessControlFromAccessRequestNotFoundError:
		return nil, types.NewErrNotFound(accessRequestId, response.Typename, response.Message)
	case *schema.AddWhoToAccessControlFromAccessRequestAddWhoToAccessControlFromAccessRequestPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("addWhoToAccessControlFromAccessRequest", response.Message)
	case *schema.AddWhoToAccessControlFromAccessRequestAddWhoToAccessControlFromAccessRequestInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

// CancelAccessRequest cancels the access request and returns it.
// PartialImplementationAction is required when the request ends as PartiallyImplemented and a grant variation exists, and ignored otherwise.
func (a *AccessRequestClient) CancelAccessRequest(ctx context.Context, input types.CancelAccessRequestInput) (*types.AccessRequest, error) {
	result, err := schema.CancelAccessRequest(ctx, a.client, input)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.CancelAccessRequest.(type) {
	case *schema.CancelAccessRequestCancelAccessRequest:
		return &response.AccessRequest, nil
	case *schema.CancelAccessRequestCancelAccessRequestNotFoundError:
		return nil, types.NewErrNotFound(input.Id, response.Typename, response.Message)
	case *schema.CancelAccessRequestCancelAccessRequestPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("cancelAccessRequest", response.Message)
	case *schema.CancelAccessRequestCancelAccessRequestInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

// CloseAccessRequest closes the access request and returns it.
// PartialImplementationAction is required when the request ends as PartiallyImplemented and a grant variation exists, and ignored otherwise.
func (a *AccessRequestClient) CloseAccessRequest(ctx context.Context, input types.CloseAccessRequestInput) (*types.AccessRequest, error) {
	result, err := schema.CloseAccessRequest(ctx, a.client, input)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.CloseAccessRequest.(type) {
	case *schema.CloseAccessRequestCloseAccessRequest:
		return &response.AccessRequest, nil
	case *schema.CloseAccessRequestCloseAccessRequestNotFoundError:
		return nil, types.NewErrNotFound(input.Id, response.Typename, response.Message)
	case *schema.CloseAccessRequestCloseAccessRequestPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("closeAccessRequest", response.Message)
	case *schema.CloseAccessRequestCloseAccessRequestInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}
