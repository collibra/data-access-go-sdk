package services

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"

	"github.com/Khan/genqlient/graphql"
	"github.com/google/uuid"
	"github.com/vektah/gqlparser/v2/gqlerror"

	"github.com/collibra/data-access-go-sdk/internal"
	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/collibra/data-access-go-sdk/types"
)

const notFoundCode = string(schema.ErrorCategoryNotFound)

type DataObjectClient struct {
	client graphql.Client
}

func NewDataObjectClient(client graphql.Client) *DataObjectClient {
	return &DataObjectClient{
		client: client,
	}
}

// GetDataObject returns a DataObject by id.
func (c *DataObjectClient) GetDataObject(ctx context.Context, id string) (*types.DataObject, error) {
	result, err := schema.GetDataObject(ctx, c.client, id)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	return &result.DataObject.DataObject, nil
}

// SetDataObjectCatalogSystem assigns the Collibra catalog system asset to a catalog anchor data object.
// A nil catalogSystemId clears the assignment.
func (c *DataObjectClient) SetDataObjectCatalogSystem(ctx context.Context, dataObjectId string, catalogSystemId *uuid.UUID) (*types.DataObject, error) {
	result, err := schema.SetDataObjectCatalogSystem(ctx, c.client, dataObjectId, catalogSystemId)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.SetDataObjectCatalogSystem.(type) {
	case *schema.SetDataObjectCatalogSystemSetDataObjectCatalogSystemDataObject:
		return &response.DataObject, nil
	case *schema.SetDataObjectCatalogSystemSetDataObjectCatalogSystemNotFoundError:
		return nil, types.NewErrNotFound(dataObjectId, response.Typename, response.Message)
	case *schema.SetDataObjectCatalogSystemSetDataObjectCatalogSystemPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("setDataObjectCatalogSystem", response.Message)
	case *schema.SetDataObjectCatalogSystemSetDataObjectCatalogSystemInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", result.SetDataObjectCatalogSystem)
	}
}

type DataObjectListOptions struct {
	order  []types.DataObjectOrderByInput
	filter *types.DataObjectFilterInput
}

// WithDataObjectListOrder sets the order of the returned DataObjects in the ListDataObjects call
func WithDataObjectListOrder(input ...types.DataObjectOrderByInput) func(options *DataObjectListOptions) {
	return func(options *DataObjectListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithDataObjectListFilter sets the filter of the returned DataObjects in the ListDataObjects call
func WithDataObjectListFilter(input *types.DataObjectFilterInput) func(options *DataObjectListOptions) {
	return func(options *DataObjectListOptions) {
		options.filter = input
	}
}

// ListDataObjects returns a list of DataObjects
// The order of the list can be specified with WithDataObjectListOrder
// A filter can be specified with WithDataObjectListFilter
// A channel is returned that can be used to receive the list of DataObjectListItem
// To close the channel ensure to cancel the context
func (c *DataObjectClient) ListDataObjects(ctx context.Context, ops ...func(options *DataObjectListOptions)) iter.Seq2[*types.DataObject, error] { //nolint:dupl
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.DataObject], error) {
		return c.ListDataObjectsPage(ctx, request, ops...)
	})
}

// ListDataObjectsPage returns one page of the DataObjects listed by ListDataObjects.
func (c *DataObjectClient) ListDataObjectsPage(ctx context.Context, request types.PageRequest, ops ...func(options *DataObjectListOptions)) (types.Page[types.DataObject], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, c.listDataObjectsLoader(&options), dataObjectEdge)
}

func (c *DataObjectClient) listDataObjectsLoader(options *DataObjectListOptions) internal.PageLoader[types.DataObjectConnectionEdgesDataObjectEdge] { //nolint:dupl
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.DataObjectConnectionEdgesDataObjectEdge, error) {
		output, err := schema.ListDataObjects(ctx, c.client, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := (output.DataObjects).(type) {
		case *schema.ListDataObjectsDataObjectsDataObjectConnection:
			return &response.PageInfo.PageInfo, response.Edges, nil
		case *schema.ListDataObjectsDataObjectsInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		case *schema.ListDataObjectsDataObjectsNotFoundError:
			return nil, nil, types.NewErrNotFound("", response.Typename, response.Message)
		case *schema.ListDataObjectsDataObjectsPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("dataObjectByExternalId", response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T'", response)
		}
	}
}

func dataObjectEdge(edge *types.DataObjectConnectionEdgesDataObjectEdge) (*string, *schema.DataObject, error) {
	cursor := edge.Cursor
	if edge.Node == nil {
		return cursor, nil, nil
	}

	return cursor, &edge.Node.DataObject, nil
}

type DataObjectByExternalIdOptions struct {
	IncludeDataSource bool
}

func WithDataObjectByExternalIdIncludeDataSource() func(options *DataObjectByExternalIdOptions) {
	return func(options *DataObjectByExternalIdOptions) {
		options.IncludeDataSource = true
	}
}

type DataObjectAccessListOptions struct {
	order  []types.DataAccessReturnItemOrderByInput
	filter *types.AccessFilterInput
}

// WithDataObjectAccessListOrder sets the order of the items returned by GetDataObjectAccessList.
func WithDataObjectAccessListOrder(input ...types.DataAccessReturnItemOrderByInput) func(*DataObjectAccessListOptions) {
	return func(options *DataObjectAccessListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithDataObjectAccessListFilter sets the filter applied by GetDataObjectAccessList.
func WithDataObjectAccessListFilter(input *types.AccessFilterInput) func(*DataObjectAccessListOptions) {
	return func(options *DataObjectAccessListOptions) {
		options.filter = input
	}
}

// GetDataObjectAccessList returns the access grants on the data object, one item per user
// that has access. Each item carries the permissions granted and the AccessControls
// that grant them (in trimmed form: id, name, action, state, category).
//
// To answer "does user Y have access to this data object and through which roles?", iterate
// the result and match item.User.Id against Y. For the current caller, resolve Y via
// UserClient.GetCurrentUser first. The convenience helper GetUserAccessToDataObject wraps
// this pattern.
//
// Note on ExpiresAt: the field on each item is only filled in when there is exactly one
// item in NearestAccessControls. When access is granted through multiple ACs, ExpiresAt
// will be nil and per-AC expirations are not surfaced by this query.
func (c *DataObjectClient) GetDataObjectAccessList(
	ctx context.Context,
	dataObjectID string,
	ops ...func(*DataObjectAccessListOptions),
) iter.Seq2[*types.GroupedDataAccessReturnItem, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.GroupedDataAccessReturnItem], error) {
		return c.GetDataObjectAccessListPage(ctx, dataObjectID, request, ops...)
	})
}

// GetDataObjectAccessListPage returns one page of the access items listed by GetDataObjectAccessList.
func (c *DataObjectClient) GetDataObjectAccessListPage(ctx context.Context, dataObjectID string, request types.PageRequest, ops ...func(*DataObjectAccessListOptions)) (types.Page[types.GroupedDataAccessReturnItem], error) {
	options := applyOptions(ops)

	loadPage := func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []schema.GroupedDataAccessReturnItemConnectionEdgesGroupedDataAccessReturnItemEdge, error) { //nolint:dupl
		output, err := schema.GetDataObjectAccessList(ctx, c.client, dataObjectID, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, dataObjectRequestError(dataObjectID, err)
		}

		switch page := output.DataObject.DistinctAccess.(type) {
		case *schema.GetDataObjectAccessListDataObjectDistinctAccessGroupedDataAccessReturnItemConnection:
			return &page.PageInfo.PageInfo, page.Edges, nil
		case *schema.GetDataObjectAccessListDataObjectDistinctAccessPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("getDataObjectAccessList", page.Message)
		case *schema.GetDataObjectAccessListDataObjectDistinctAccessNotFoundError:
			return nil, nil, types.NewErrNotFound(dataObjectID, page.Typename, page.Message)
		case *schema.GetDataObjectAccessListDataObjectDistinctAccessInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(page.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", page, types.ErrUnknownType)
		}
	}

	edgeFn := func(edge *schema.GroupedDataAccessReturnItemConnectionEdgesGroupedDataAccessReturnItemEdge) (*string, *schema.GroupedDataAccessReturnItem, error) {
		cursor := edge.Cursor
		if edge.Node == nil {
			return cursor, nil, nil
		}
		return cursor, &edge.Node.GroupedDataAccessReturnItem, nil
	}

	return internal.FetchPage(ctx, request, loadPage, edgeFn)
}

// GetDataObjectAccessCount counts the users with access to the data object, using the same filter as GetDataObjectAccessList.
// The backend caps the count, so it can come back as "150+". If the backend sends no count, it returns types.ErrNoAccessCount.
func (c *DataObjectClient) GetDataObjectAccessCount(ctx context.Context, dataObjectID string, filter *types.AccessFilterInput) (string, error) {
	output, err := schema.GetDataObjectAccessCount(ctx, c.client, dataObjectID, filter)
	if err != nil {
		return "", dataObjectRequestError(dataObjectID, err)
	}

	switch page := output.DataObject.DistinctAccess.(type) {
	case *schema.GetDataObjectAccessCountDataObjectDistinctAccessGroupedDataAccessReturnItemConnection:
		if page.LimitedCount == nil {
			return "", fmt.Errorf("data object %q: %w", dataObjectID, types.ErrNoAccessCount)
		}

		return *page.LimitedCount, nil
	case *schema.GetDataObjectAccessCountDataObjectDistinctAccessPermissionDeniedError:
		return "", types.NewErrPermissionDenied("getDataObjectAccessCount", page.Message)
	case *schema.GetDataObjectAccessCountDataObjectDistinctAccessNotFoundError:
		return "", types.NewErrNotFound(dataObjectID, page.Typename, page.Message)
	case *schema.GetDataObjectAccessCountDataObjectDistinctAccessInvalidInputError:
		return "", types.NewErrInvalidInput(page.Message)
	default:
		return "", fmt.Errorf("unexpected type '%T': %w", page, types.ErrUnknownType)
	}
}

type DataObjectAccessControlListOptions struct {
	order  []types.AccessControlOrderByInput
	filter *types.AccessControlForDataObjectFilterInput
}

// WithDataObjectAccessControlListOrder sets the order for ListDataObjectAccessControls.
func WithDataObjectAccessControlListOrder(input ...types.AccessControlOrderByInput) func(*DataObjectAccessControlListOptions) {
	return func(options *DataObjectAccessControlListOptions) {
		options.order = append(options.order, input...)
	}
}

// WithDataObjectAccessControlListFilter sets the filter for ListDataObjectAccessControls.
// Set IncludeDataObjectInheritance to Child or Both to include access controls on children, like Masks on a table's columns.
func WithDataObjectAccessControlListFilter(input *types.AccessControlForDataObjectFilterInput) func(*DataObjectAccessControlListOptions) {
	return func(options *DataObjectAccessControlListOptions) {
		options.filter = input
	}
}

// ListDataObjectAccessControls returns the AccessControls that have the data object in their WHAT list.
// Unlike ListAccessControls with DataObjectInWhat, it can also look at the data object's children.
func (c *DataObjectClient) ListDataObjectAccessControls(ctx context.Context, dataObjectID string, ops ...func(*DataObjectAccessControlListOptions)) iter.Seq2[*types.AccessControl, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.AccessControl], error) {
		return c.ListDataObjectAccessControlsPage(ctx, dataObjectID, request, ops...)
	})
}

// ListDataObjectAccessControlsPage returns one page of ListDataObjectAccessControls.
func (c *DataObjectClient) ListDataObjectAccessControlsPage(ctx context.Context, dataObjectID string, request types.PageRequest, ops ...func(*DataObjectAccessControlListOptions)) (types.Page[types.AccessControl], error) {
	options := applyOptions(ops)

	loadPage := func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []schema.AccessControlConnectionEdgesAccessControlEdge, error) { //nolint:dupl
		output, err := schema.ListDataObjectAccessControls(ctx, c.client, dataObjectID, cursor, new(limit), options.filter, options.order)
		if err != nil {
			return nil, nil, dataObjectRequestError(dataObjectID, err)
		}

		switch page := output.DataObject.AccessControls.(type) {
		case *schema.ListDataObjectAccessControlsDataObjectAccessControlsAccessControlConnection:
			return &page.PageInfo.PageInfo, page.Edges, nil
		case *schema.ListDataObjectAccessControlsDataObjectAccessControlsPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("listDataObjectAccessControls", page.Message)
		case *schema.ListDataObjectAccessControlsDataObjectAccessControlsNotFoundError:
			return nil, nil, types.NewErrNotFound(dataObjectID, page.Typename, page.Message)
		case *schema.ListDataObjectAccessControlsDataObjectAccessControlsInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(page.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", page, types.ErrUnknownType)
		}
	}

	return internal.FetchPage(ctx, request, loadPage, accessControlEdge)
}

// GetUserAccessToDataObject returns the access (permissions and granting AccessControls)
// that user userID has on the given data object, or nil if the user has no access.
//
// This is a convenience wrapper around GetDataObjectAccessList that iterates the result and
// matches on item.User.Id. Filter and ordering options are forwarded to the underlying call.
//
// Note on ExpiresAt: see GetDataObjectAccessList — the field is only populated when access
// is granted through a single AccessControl.
func (c *DataObjectClient) GetUserAccessToDataObject(
	ctx context.Context,
	dataObjectID string,
	userID string,
	ops ...func(*DataObjectAccessListOptions),
) (*types.GroupedDataAccessReturnItem, error) {
	for item, err := range c.GetDataObjectAccessList(ctx, dataObjectID, ops...) {
		if err != nil {
			return nil, err
		}

		if item != nil && item.User.Id == userID {
			return item, nil
		}
	}

	return nil, nil
}

// GetDataObjectIdByName returns the ID of the DataObject with the given name and dataSource.
func (c *DataObjectClient) GetDataObjectIdByName(ctx context.Context, fullName string, dataSource string, ops ...func(options *DataObjectByExternalIdOptions)) (string, error) {
	options := DataObjectByExternalIdOptions{}
	for _, op := range ops {
		op(&options)
	}

	result, err := schema.DataObjectByExternalId(ctx, c.client, fullName, dataSource, options.IncludeDataSource)
	if err != nil {
		return "", types.NewErrClient(err)
	}

	switch response := (result.DataObjects).(type) {
	case *schema.DataObjectByExternalIdDataObjectsDataObjectConnection:
		if len(response.Edges) != 1 || response.Edges[0].Node == nil {
			if notFoundErr := c.findMissingDataSource(ctx, dataSource); notFoundErr != nil {
				return "", notFoundErr
			}

			return "", fmt.Errorf("expected 1 data object but got %d", len(response.Edges))
		}

		return response.Edges[0].Node.Id, nil
	case *schema.DataObjectByExternalIdDataObjectsInvalidInputError:
		return "", types.NewErrInvalidInput(response.Message)
	case *schema.DataObjectByExternalIdDataObjectsNotFoundError:
		return "", types.NewErrNotFound("", response.Typename, response.Message)
	case *schema.DataObjectByExternalIdDataObjectsPermissionDeniedError:
		return "", types.NewErrPermissionDenied("dataObjectByExternalId", response.Message)
	default:
		return "", fmt.Errorf("unexpected type '%T'", response)
	}
}

// findMissingDataSource checks whether dataSourceID refers to an existing DataSource, returning
// a *types.ErrNotFound if it does not. It returns nil if the DataSource exists or if the
// existence check itself fails, so callers can fall back to their own error in that case.
func (c *DataObjectClient) findMissingDataSource(ctx context.Context, dataSourceID string) *types.ErrNotFound {
	result, err := schema.GetDataSource(ctx, c.client, dataSourceID)
	if err != nil {
		return nil //nolint:nilerr // existence check is best-effort; caller falls back to its own error
	}

	if notFound, ok := result.DataSource.(*schema.GetDataSourceDataSourceNotFoundError); ok {
		return types.NewErrNotFound(dataSourceID, notFound.Typename, notFound.Message)
	}

	return nil
}

// dataObjectRequestError returns ErrNotFound if the data object doesn't exist, and ErrClient otherwise.
func dataObjectRequestError(dataObjectID string, err error) error {
	if msg, ok := notFoundGraphQLMessage(err); ok {
		notFoundTypename := "NotFoundError"

		return types.NewErrNotFound(dataObjectID, &notFoundTypename, msg)
	}

	return types.NewErrClient(err)
}

// notFoundGraphQLMessage inspects err for a raw GraphQL error signaling that the requested
// entity does not exist, and returns its server message.
func notFoundGraphQLMessage(err error) (string, bool) {
	var gqlErrs gqlerror.List
	if !errors.As(err, &gqlErrs) {
		return "", false
	}

	for _, gqlErr := range gqlErrs {
		if code, ok := gqlErr.Extensions["code"].(string); ok && strings.EqualFold(code, notFoundCode) {
			return gqlErr.Message, true
		}

		if strings.HasSuffix(gqlErr.Message, "("+notFoundCode+")") {
			return gqlErr.Message, true
		}
	}

	return "", false
}
