package services

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/Khan/genqlient/graphql"

	"github.com/collibra/data-access-go-sdk/internal"
	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/collibra/data-access-go-sdk/types"
)

type AccessControlClient struct {
	client graphql.Client
}

func NewAccessControlClient(client graphql.Client) *AccessControlClient {
	return &AccessControlClient{
		client: client,
	}
}

// CreateAccessControl creates a new AccessControl.
// The valid AccessControl is returned if the creation is successful.
// Otherwise, an error is returned
func (a *AccessControlClient) CreateAccessControl(ctx context.Context, ap types.AccessControlInput) (*types.AccessControl, error) {
	result, err := schema.CreateAccessControl(ctx, a.client, ap)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.CreateAccessControl.(type) {
	case *schema.CreateAccessControlCreateAccessControl:
		return &response.AccessControl, nil
	case *schema.CreateAccessControlCreateAccessControlAccessControlWithOptionalAccessRequests:
		return &response.AccessControl.AccessControl, nil
	case *schema.CreateAccessControlCreateAccessControlPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("createAccessControl", response.Message)
	case *schema.CreateAccessControlCreateAccessControlInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", response)
	}
}

type UpdateAccessControlOptions struct {
	overrideLocks bool
}

func WithAccessControlOverrideLocks() func(options *UpdateAccessControlOptions) {
	return func(options *UpdateAccessControlOptions) {
		options.overrideLocks = true
	}
}

// UpdateAccessControl updates an existing AccessControl.
// The updated AccessControl is returned if the update is successful.
// Otherwise, an error is returned.
func (a *AccessControlClient) UpdateAccessControl(ctx context.Context, id string, ap schema.AccessControlInput, ops ...func(options *UpdateAccessControlOptions)) (*types.AccessControl, error) {
	options := UpdateAccessControlOptions{}
	for _, op := range ops {
		op(&options)
	}

	result, err := schema.UpdateAccessControl(ctx, a.client, id, ap, &options.overrideLocks)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.UpdateAccessControl.(type) {
	case *schema.UpdateAccessControlUpdateAccessControl:
		return &response.AccessControl, nil
	case *schema.UpdateAccessControlUpdateAccessControlAccessControlWithOptionalAccessRequests:
		return &response.AccessControl.AccessControl, nil
	case *schema.UpdateAccessControlUpdateAccessControlPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("updateAccessControl", response.Message)
	case *schema.UpdateAccessControlUpdateAccessControlInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	case *schema.UpdateAccessControlUpdateAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", response)
	}
}

// DeleteAccessControl deletes an existing AccessControl.
// If the deletion is successful, nil is returned.
// Otherwise, an error is returned.
func (a *AccessControlClient) DeleteAccessControl(ctx context.Context, id string, ops ...func(options *UpdateAccessControlOptions)) error {
	options := UpdateAccessControlOptions{}
	for _, op := range ops {
		op(&options)
	}

	result, err := schema.DeleteAccessControl(ctx, a.client, id, &options.overrideLocks)
	if err != nil {
		return types.NewErrClient(err)
	}

	switch response := result.DeleteAccessControl.(type) {
	case *schema.DeleteAccessControlDeleteAccessControl:
		return nil
	case *schema.DeleteAccessControlDeleteAccessControlPermissionDeniedError:
		return types.NewErrPermissionDenied("deleteAccessControl", response.Message)
	case *schema.DeleteAccessControlDeleteAccessControlNotFoundError:
		return types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.DeleteAccessControlDeleteAccessControlInvalidInputError:
		return types.NewErrInvalidInput(response.Message)
	default:
		return fmt.Errorf("unexpected response type: %T", response)
	}
}

func (a *AccessControlClient) ActivateAccessControl(ctx context.Context, id string) (*types.AccessControl, error) {
	result, err := schema.ActivateAccessControl(ctx, a.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.ActivateAccessControl.(type) {
	case *schema.ActivateAccessControlActivateAccessControl:
		return &response.AccessControl, nil
	case *schema.ActivateAccessControlActivateAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.ActivateAccessControlActivateAccessControlPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("activateAccessControl", response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", response)
	}
}

func (a *AccessControlClient) DeactivateAccessControl(ctx context.Context, id string) (*types.AccessControl, error) {
	result, err := schema.DeactivateAccessControl(ctx, a.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.DeactivateAccessControl.(type) {
	case *schema.DeactivateAccessControlDeactivateAccessControl:
		return &response.AccessControl, nil
	case *schema.DeactivateAccessControlDeactivateAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.DeactivateAccessControlDeactivateAccessControlPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("deactivateAccessControl", response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", response)
	}
}

// GetAccessControl returns a specific AccessControl
func (a *AccessControlClient) GetAccessControl(ctx context.Context, id string) (*types.AccessControl, error) {
	result, err := schema.GetAccessControl(ctx, a.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.AccessControl.(type) {
	case *schema.GetAccessControlAccessControl:
		return &response.AccessControl, nil
	case *schema.GetAccessControlAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.GetAccessControlAccessControlPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("getAccessControl", response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", response)
	}
}

type AccessControlListOptions struct {
	order  []types.AccessControlOrderByInput
	filter *types.AccessControlFilterInput
}

// WithAccessControlListOrder can be used to specify the order of the returned AccessControl.
func WithAccessControlListOrder(input ...types.AccessControlOrderByInput) func(options *AccessControlListOptions) {
	return func(options *AccessControlListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithAccessControlListFilter can be used to filter the returned AccessControls.
func WithAccessControlListFilter(input *types.AccessControlFilterInput) func(options *AccessControlListOptions) {
	return func(options *AccessControlListOptions) {
		options.filter = input
	}
}

// ListAccessControls returns a list of AccessControls.
// The order of the list can be specified with WithAccessControlListOrder.
// A filter can be specified with WithAccessControlListFilter.
// A channel is returned that can be used to receive the list of AccessControls.
// To close the channel ensure to cancel the context.
func (a *AccessControlClient) ListAccessControls(ctx context.Context, ops ...func(*AccessControlListOptions)) iter.Seq2[*types.AccessControl, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessControl], error) {
		return a.ListAccessControlsPage(ctx, request, ops...)
	})
}

// ListAccessControlsPage returns one page of the AccessControls listed by ListAccessControls.
func (a *AccessControlClient) ListAccessControlsPage(ctx context.Context, request types.PageRequest, ops ...func(*AccessControlListOptions)) (types.Page[types.AccessControl], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.listAccessControlsLoader(&options), accessControlEdge)
}

func (a *AccessControlClient) listAccessControlsLoader(options *AccessControlListOptions) internal.PageLoader[schema.AccessControlConnectionEdgesAccessControlEdge] {
	return func(ctx context.Context, cursor *string, limit int) (*schema.PageInfo, []schema.AccessControlConnectionEdgesAccessControlEdge, error) {
		output, err := schema.ListAccessControls(ctx, a.client, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch page := output.AccessControls.(type) {
		case *schema.ListAccessControlsAccessControlsAccessControlConnection:
			return &page.PageInfo.PageInfo, page.Edges, nil
		case *schema.ListAccessControlsAccessControlsPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("listAccessControls", page.Message)
		default:
			return nil, nil, errors.New("unreachable")
		}
	}
}

func accessControlEdge(edge *schema.AccessControlConnectionEdgesAccessControlEdge) (*string, *schema.AccessControl, error) {
	cursor := edge.Cursor
	if edge.Node == nil {
		return cursor, nil, nil
	}

	return cursor, &edge.Node.AccessControl, nil
}

type AccessControlWhoListOptions struct {
	order  []types.AccessControlWhoOrderByInput
	filter *types.AccessControlWhoListFilter
	unpack bool
}

// WithAccessControlWhoListUnpack lists the users reached through groups and inherited roles instead of the direct who items.
// Deleted or inactive access controls in the inheritance chain never pass access on.
// The filter set with WithAccessControlWhoListFilter applies to the unpacked list too.
func WithAccessControlWhoListUnpack(unpack bool) func(options *AccessControlWhoListOptions) {
	return func(options *AccessControlWhoListOptions) {
		options.unpack = unpack
	}
}

// WithAccessControlWhoListFilter can be used to filter the returned AccessControlWhoList (search, targetUser, entityType, ...).
// When omitted, the list is not filtered.
func WithAccessControlWhoListFilter(filter *types.AccessControlWhoListFilter) func(options *AccessControlWhoListOptions) {
	return func(options *AccessControlWhoListOptions) {
		options.filter = filter
	}
}

// WithAccessControlWhoListOrder can be used to specify the order of the returned AccessControlWhoList
func WithAccessControlWhoListOrder(input ...schema.AccessControlWhoOrderByInput) func(options *AccessControlWhoListOptions) {
	return func(options *AccessControlWhoListOptions) {
		options.order = append(options.order, input...)
	}
}

// GetAccessControlWhoList returns all who items of an AccessControl.
// The order of the list can be specified with WithAccessControlWhoListOrder.
// A channel is returned that can be used to receive the list of AccessWhoItem.
// To close the channel ensure to cancel the context.
func (a *AccessControlClient) GetAccessControlWhoList(ctx context.Context, id string, ops ...func(*AccessControlWhoListOptions)) iter.Seq2[*types.AccessWhoItem, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessWhoItem], error) {
		return a.GetAccessControlWhoListPage(ctx, id, request, ops...)
	})
}

// GetAccessControlWhoListPage returns one page of the who items listed by GetAccessControlWhoList.
func (a *AccessControlClient) GetAccessControlWhoListPage(ctx context.Context, id string, request types.PageRequest, ops ...func(*AccessControlWhoListOptions)) (types.Page[types.AccessWhoItem], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.accessControlWhoListLoader(id, &options), accessWhoItemEdge)
}

func (a *AccessControlClient) accessControlWhoListLoader(id string, options *AccessControlWhoListOptions) internal.PageLoader[types.AccessWhoItemConnectionEdgesAccessWhoItemEdge] { //nolint:dupl
	if options.unpack {
		return a.accessControlUnpackedWhoListLoader(id, options)
	}

	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.AccessWhoItemConnectionEdgesAccessWhoItemEdge, error) { //nolint:dupl
		output, err := schema.GetAccessControlWhoList(ctx, a.client, id, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch ap := output.AccessControl.(type) {
		case *schema.GetAccessControlWhoListAccessControl:
			switch whoList := ap.WhoList.(type) {
			case *schema.GetAccessControlWhoListAccessControlWhoListAccessWhoItemConnection:
				return &whoList.PageInfo.PageInfo, whoList.Edges, nil
			case *schema.GetAccessControlWhoListAccessControlWhoListPermissionDeniedError:
				return nil, nil, types.NewErrPermissionDenied("getAccessControlWhoList", whoList.Message)
			}
		case *schema.GetAccessControlWhoListAccessControlNotFoundError:
			return nil, nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
		case *schema.GetAccessControlWhoListAccessControlPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getAccessControlWhoList", ap.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", ap, types.ErrUnknownType)
		}

		return nil, nil, errors.New("unreachable")
	}
}

// accessControlUnpackedWhoListLoader reads the `who` field, because the deprecated `whoList` cannot unpack.
func (a *AccessControlClient) accessControlUnpackedWhoListLoader(id string, options *AccessControlWhoListOptions) internal.PageLoader[types.AccessWhoItemConnectionEdgesAccessWhoItemEdge] { //nolint:dupl
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.AccessWhoItemConnectionEdgesAccessWhoItemEdge, error) {
		output, err := schema.GetAccessControlWho(ctx, a.client, id, cursor, new(limit), new(true), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch ap := output.AccessControl.(type) {
		case *schema.GetAccessControlWhoAccessControl:
			switch who := ap.Who.(type) {
			case *schema.GetAccessControlWhoAccessControlWhoAccessWhoItemConnection:
				return &who.PageInfo.PageInfo, who.Edges, nil
			case *schema.GetAccessControlWhoAccessControlWhoPermissionDeniedError:
				return nil, nil, types.NewErrPermissionDenied("getAccessControlWho", who.Message)
			default:
				return nil, nil, fmt.Errorf("unexpected type '%T': %w", who, types.ErrUnknownType)
			}
		case *schema.GetAccessControlWhoAccessControlNotFoundError:
			return nil, nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
		case *schema.GetAccessControlWhoAccessControlPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getAccessControlWho", ap.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", ap, types.ErrUnknownType)
		}
	}
}

func accessWhoItemEdge(edge *types.AccessWhoItemConnectionEdgesAccessWhoItemEdge) (*string, *schema.AccessWhoItem, error) {
	cursor := edge.Cursor
	if edge.Node == nil {
		return cursor, nil, nil
	}

	return cursor, &edge.Node.AccessWhoItem, nil
}

type AccessControlWhatListOptions struct {
	order  []types.AccessWhatOrderByInput
	filter *types.AccessWhatFilterInput
}

// WithAccessControlWhatListOrder can be used to specify the order of the returned AccessControlWhatList
func WithAccessControlWhatListOrder(input ...types.AccessWhatOrderByInput) func(options *AccessControlWhatListOptions) {
	return func(options *AccessControlWhatListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithAccessControlWhatListFilter can be used to filter the returned AccessControlWhatList.
func WithAccessControlWhatListFilter(input *types.AccessWhatFilterInput) func(options *AccessControlWhatListOptions) {
	return func(options *AccessControlWhatListOptions) {
		options.filter = input
	}
}

// GetAccessControlWhatDataObjectList returns all what items of an AccessControl.
// The order of the list can be specified with WithAccessControlWhatListOrder.
// A channel is returned that can be used to receive the list of AccessWhatDataObjectItem.
// To close the channel ensure to cancel the context.
func (a *AccessControlClient) GetAccessControlWhatDataObjectList(ctx context.Context, id string, ops ...func(*AccessControlWhatListOptions)) iter.Seq2[*types.AccessWhatDataObjectItem, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessWhatDataObjectItem], error) {
		return a.GetAccessControlWhatDataObjectListPage(ctx, id, request, ops...)
	})
}

// GetAccessControlWhatDataObjectListPage returns one page of the what data object items listed by GetAccessControlWhatDataObjectList.
func (a *AccessControlClient) GetAccessControlWhatDataObjectListPage(ctx context.Context, id string, request types.PageRequest, ops ...func(*AccessControlWhatListOptions)) (types.Page[types.AccessWhatDataObjectItem], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.accessControlWhatDataObjectListLoader(id, &options), accessWhatDataObjectItemEdge)
}

func (a *AccessControlClient) accessControlWhatDataObjectListLoader(id string, options *AccessControlWhatListOptions) internal.PageLoader[types.AccessWhatDataObjectItemConnectionEdgesAccessWhatDataObjectItemEdge] { //nolint:dupl
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.AccessWhatDataObjectItemConnectionEdgesAccessWhatDataObjectItemEdge, error) { //nolint:dupl
		output, err := schema.GetAccessControlWhatDataObjectList(ctx, a.client, id, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch ap := output.AccessControl.(type) {
		case *schema.GetAccessControlWhatDataObjectListAccessControl:
			switch whatList := ap.WhatDataObjects.(type) {
			case *schema.GetAccessControlWhatDataObjectListAccessControlWhatDataObjectsAccessWhatDataObjectItemConnection:
				return &whatList.PageInfo.PageInfo, whatList.Edges, nil
			case *schema.GetAccessControlWhatDataObjectListAccessControlWhatDataObjectsPermissionDeniedError:
				return nil, nil, types.NewErrPermissionDenied("getAccessControlWhatDataObjectList", whatList.Message)
			}
		case *schema.GetAccessControlWhatDataObjectListAccessControlNotFoundError:
			return nil, nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
		case *schema.GetAccessControlWhatDataObjectListAccessControlPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getAccessControlWhatDataObjectList", ap.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", ap, types.ErrUnknownType)
		}

		return nil, nil, errors.New("unreachable")
	}
}

func accessWhatDataObjectItemEdge(edge *types.AccessWhatDataObjectItemConnectionEdgesAccessWhatDataObjectItemEdge) (*string, *schema.AccessWhatDataObjectItem, error) {
	cursor := edge.Cursor
	if edge.Node == nil {
		return cursor, nil, nil
	}

	return cursor, &edge.Node.AccessWhatDataObjectItem, nil
}

// AccessControlWhatAccessControlListOptions options for listing what access controls of an AccessControl.
type AccessControlWhatAccessControlListOptions struct {
	order  []types.AccessWhatOrderByInput
	filter *types.AccessControlWhatAccessControlFilterInput
}

// WithAccessControlWhatAccessControlListOrder can be used to specify the order of the returned AccessControlWhatAccessControlList
func WithAccessControlWhatAccessControlListOrder(input ...schema.AccessWhatOrderByInput) func(options *AccessControlWhatAccessControlListOptions) {
	return func(options *AccessControlWhatAccessControlListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithAccessControlWhatAccessControlListFilter can be used to specify the filter of the returned AccessControlWhatAccessControlList.
func WithAccessControlWhatAccessControlListFilter(filter *types.AccessControlWhatAccessControlFilterInput) func(options *AccessControlWhatAccessControlListOptions) {
	return func(options *AccessControlWhatAccessControlListOptions) {
		options.filter = filter
	}
}

// GetAccessControlWhatAccessControlList returns all what access controls of an AccessControl.
func (a *AccessControlClient) GetAccessControlWhatAccessControlList(ctx context.Context, id string, ops ...func(*AccessControlWhatAccessControlListOptions)) iter.Seq2[*types.AccessWhatAccessControlItem, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessWhatAccessControlItem], error) {
		return a.GetAccessControlWhatAccessControlListPage(ctx, id, request, ops...)
	})
}

// GetAccessControlWhatAccessControlListPage returns one page of the what access control items listed by GetAccessControlWhatAccessControlList.
func (a *AccessControlClient) GetAccessControlWhatAccessControlListPage(ctx context.Context, id string, request types.PageRequest, ops ...func(*AccessControlWhatAccessControlListOptions)) (types.Page[types.AccessWhatAccessControlItem], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, a.accessControlWhatAccessControlListLoader(id, &options), accessWhatAccessControlItemEdge)
}

func (a *AccessControlClient) accessControlWhatAccessControlListLoader(id string, options *AccessControlWhatAccessControlListOptions) internal.PageLoader[types.AccessWhatAccessControlItemConnectionEdgesAccessWhatAccessControlItemEdge] {
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.AccessWhatAccessControlItemConnectionEdgesAccessWhatAccessControlItemEdge, error) {
		output, err := schema.GetAccessControlWhatAccessControls(ctx, a.client, id, cursor, new(limit), options.order, options.filter)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch ap := output.AccessControl.(type) {
		case *schema.GetAccessControlWhatAccessControlsAccessControl:
			switch whatList := ap.WhatAccessControls.(type) {
			case *schema.GetAccessControlWhatAccessControlsAccessControlWhatAccessControlsAccessWhatAccessControlItemConnection:
				return &whatList.PageInfo.PageInfo, whatList.Edges, nil
			case *schema.GetAccessControlWhatAccessControlsAccessControlWhatAccessControlsPermissionDeniedError:
				return nil, nil, types.NewErrPermissionDenied("getAccessControlWhatAccessControls", whatList.Message)
			case *schema.GetAccessControlWhatAccessControlsAccessControlWhatAccessControlsInvalidInputError:
				return nil, nil, types.NewErrInvalidInput(whatList.Message)
			case *schema.GetAccessControlWhatAccessControlsAccessControlWhatAccessControlsNotFoundError:
				return nil, nil, types.NewErrNotFound("", whatList.Typename, whatList.Message)
			default:
				return nil, nil, fmt.Errorf("unexpected type '%T': %w", whatList, types.ErrUnknownType)
			}
		case *schema.GetAccessControlWhatAccessControlsAccessControlNotFoundError:
			return nil, nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
		case *schema.GetAccessControlWhatAccessControlsAccessControlPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("accessControl", ap.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", ap, types.ErrUnknownType)
		}
	}
}

func accessWhatAccessControlItemEdge(edge *types.AccessWhatAccessControlItemConnectionEdgesAccessWhatAccessControlItemEdge) (*string, *types.AccessWhatAccessControlItem, error) {
	cursor := edge.Cursor
	if edge.Node == nil {
		return cursor, nil, nil
	}

	return cursor, &edge.Node.AccessWhatAccessControlItem, nil
}

type AccessControlAbacWhatScopeListOptions struct {
	order  []types.AccessWhatOrderByInput
	search *string
}

// WithAccessControlAbacWhatScopeListOrder can be used to specify the order of the returned AccessControlAbacWhatScopeList.
func WithAccessControlAbacWhatScopeListOrder(input ...types.AccessWhatOrderByInput) func(options *AccessControlAbacWhatScopeListOptions) {
	return func(options *AccessControlAbacWhatScopeListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithAccessControlAbacWhatScopeListSearch can be used to specify the search of the returned Access
func WithAccessControlAbacWhatScopeListSearch(search string) func(options *AccessControlAbacWhatScopeListOptions) {
	return func(options *AccessControlAbacWhatScopeListOptions) {
		options.search = &search
	}
}

// GetAccessControlAbacWhatScope returns all abac what scopes of an AccessControl
// id is the id of the AccessControl
// WithAccessControlAbacWhatScopeListSearch can be used to specify the search of the returned types.DataObject
// WithAccessControlAbacWhatScopeListOrder can be used to specify the order of the returned types.DataObject
func (a *AccessControlClient) GetAccessControlAbacWhatScope(ctx context.Context, id string, abacRule string, ops ...func(*AccessControlAbacWhatScopeListOptions)) iter.Seq2[*types.DataObject, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.DataObject], error) {
		return a.GetAccessControlAbacWhatScopePage(ctx, id, abacRule, request, ops...)
	})
}

// GetAccessControlAbacWhatScopePage returns one page of the data objects listed by GetAccessControlAbacWhatScope.
func (a *AccessControlClient) GetAccessControlAbacWhatScopePage(ctx context.Context, id string, abacRule string, request types.PageRequest, ops ...func(*AccessControlAbacWhatScopeListOptions)) (types.Page[types.DataObject], error) {
	options := applyOptions(ops)

	loadPage := func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.DataObjectConnectionEdgesDataObjectEdge, error) {
		output, err := schema.ListAccessControlAbacWhatScope(ctx, a.client, id, cursor, new(limit), options.search, abacRule, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch ap := output.AccessControl.(type) {
		case *schema.ListAccessControlAbacWhatScopeAccessControl:
			switch whatList := ap.WhatAbacScope.(type) {
			case *schema.ListAccessControlAbacWhatScopeAccessControlWhatAbacScopeDataObjectConnection:
				return &whatList.PageInfo.PageInfo, whatList.Edges, nil
			case *schema.ListAccessControlAbacWhatScopeAccessControlWhatAbacScopePermissionDeniedError:
				return nil, nil, types.NewErrPermissionDenied("accessControlWhatAbacScopeList", whatList.Message)
			default:
				return nil, nil, fmt.Errorf("unexpected type '%T': %w", whatList, types.ErrUnknownType)
			}
		case *schema.ListAccessControlAbacWhatScopeAccessControlPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("accessControl", ap.Message)
		case *schema.ListAccessControlAbacWhatScopeAccessControlNotFoundError:
			return nil, nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", ap, types.ErrUnknownType)
		}
	}

	edgeFn := func(edge *types.DataObjectConnectionEdgesDataObjectEdge) (*string, *types.DataObject, error) {
		cursor := edge.Cursor
		if edge.Node == nil {
			return cursor, nil, nil
		}
		return cursor, &edge.Node.DataObject, nil
	}

	return internal.FetchPage(ctx, request, loadPage, edgeFn)
}

// AccessControlWhoCountOptions options for counting the who items of an AccessControl.
type AccessControlWhoCountOptions struct {
	unpack bool
	filter *types.AccessControlWhoListFilter
}

// WithAccessControlWhoCountUnpack counts the (unique) users reached through groups and inherited roles, instead of the direct who items.
func WithAccessControlWhoCountUnpack(unpack bool) func(options *AccessControlWhoCountOptions) {
	return func(options *AccessControlWhoCountOptions) {
		options.unpack = unpack
	}
}

// WithAccessControlWhoCountFilter restricts the count to the who items matching the filter,
// e.g. targetUser or targetAccessControl to count a single beneficiary.
func WithAccessControlWhoCountFilter(filter *types.AccessControlWhoListFilter) func(options *AccessControlWhoCountOptions) {
	return func(options *AccessControlWhoCountOptions) {
		options.filter = filter
	}
}

// GetAccessControlWhoCount returns the number of who items of an AccessControl without listing them.
// Without options the direct who items are counted; use WithAccessControlWhoCountUnpack and WithAccessControlWhoCountFilter
// to count a single beneficiary reached through groups and inherited roles.
func (a *AccessControlClient) GetAccessControlWhoCount(ctx context.Context, id string, ops ...func(*AccessControlWhoCountOptions)) (*types.Count, error) {
	options := applyOptions(ops)

	var unpack *bool
	if options.unpack {
		unpack = new(true)
	}

	output, err := schema.GetAccessControlWhoCount(ctx, a.client, id, unpack, options.filter)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch ap := output.AccessControl.(type) {
	case *schema.GetAccessControlWhoCountAccessControl:
		return &ap.NumberOfWho.Count, nil
	case *schema.GetAccessControlWhoCountAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
	case *schema.GetAccessControlWhoCountAccessControlPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("getAccessControlWhoCount", ap.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", ap, types.ErrUnknownType)
	}
}

// GetAccessControlWhatDataObjectCount returns the number of WHAT data objects linked to an AccessControl,
// directly or through inheritance, without listing them. Total is nil when no count is returned.
func (a *AccessControlClient) GetAccessControlWhatDataObjectCount(ctx context.Context, id string) (*types.Count, error) {
	output, err := schema.GetAccessControlWhatDataObjectCount(ctx, a.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch ap := output.AccessControl.(type) {
	case *schema.GetAccessControlWhatDataObjectCountAccessControl:
		if c := ap.NumberOfDataObjects; c != nil {
			return &c.Count, nil
		}

		return &types.Count{}, nil
	case *schema.GetAccessControlWhatDataObjectCountAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
	default:
		return nil, countResultError("getAccessControlWhatDataObjectCount", ap)
	}
}

// GetAccessControlWhatAccessControlCount returns the number of WHAT access controls of an AccessControl without listing them.
// The filter is the same as the one of GetAccessControlWhatAccessControlList; nil counts all.
// Total is nil when no count is returned.
func (a *AccessControlClient) GetAccessControlWhatAccessControlCount(ctx context.Context, id string, filter *types.AccessControlWhatAccessControlFilterInput) (*types.Count, error) {
	output, err := schema.GetAccessControlWhatAccessControlCount(ctx, a.client, id, filter)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch ap := output.AccessControl.(type) {
	case *schema.GetAccessControlWhatAccessControlCountAccessControl:
		if c := ap.NumberOfWhatAccessControls; c != nil {
			return &c.Count, nil
		}

		return &types.Count{}, nil
	case *schema.GetAccessControlWhatAccessControlCountAccessControlNotFoundError:
		return nil, types.NewErrNotFound(id, ap.Typename, ap.Message)
	default:
		return nil, countResultError("getAccessControlWhatAccessControlCount", ap)
	}
}

// countResultError maps the permission denied member of a count result, or an unexpected member, to an error.
func countResultError(operation string, result any) error {
	if denied, ok := result.(interface{ GetMessage() string }); ok {
		return types.NewErrPermissionDenied(operation, denied.GetMessage())
	}

	return fmt.Errorf("unexpected type '%T': %w", result, types.ErrUnknownType)
}

// GetCurrentPermissions returns the permissions (scope and action, e.g. "access_control" and "createGrant") the calling user holds,
// narrowed by the permission selections of the filter. A nil filter returns all permissions.
func (a *AccessControlClient) GetCurrentPermissions(ctx context.Context, filter *types.PermissionFilter) ([]types.ApplicationPermission, error) {
	// A null filter is refused, while an empty one selects every permission.
	if filter == nil {
		filter = &types.PermissionFilter{}
	}

	output, err := schema.GetCurrentPermissions(ctx, a.client, filter)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	permissions := make([]types.ApplicationPermission, 0, len(output.CurrentPermissions))
	for i := range output.CurrentPermissions {
		permissions = append(permissions, output.CurrentPermissions[i].ApplicationPermission)
	}

	return permissions, nil
}
