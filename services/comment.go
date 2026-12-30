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

type CommentClient struct {
	client graphql.Client
}

func NewCommentClient(client graphql.Client) *CommentClient {
	return &CommentClient{
		client: client,
	}
}

type CommentListOptions struct {
	order []types.CommentOrderByInput
}

// WithCommentListOrder sets the order of the comments returned by ListComments and ListCommentThread.
// The default is by creation time, ascending.
func WithCommentListOrder(input ...types.CommentOrderByInput) func(options *CommentListOptions) {
	return func(options *CommentListOptions) {
		options.order = append(options.order, input...)
	}
}

func (o *CommentListOptions) orderOrDefault() []types.CommentOrderByInput {
	if len(o.order) > 0 {
		return o.order
	}

	return []types.CommentOrderByInput{{CreatedAt: new(types.SortAsc)}}
}

// ListComments returns the top-level comments of the entity, with every kind of message. Replies are not included, see ListCommentThread.
// To close the iterator ensure to cancel the context.
func (c *CommentClient) ListComments(ctx context.Context, entityId string, ops ...func(options *CommentListOptions)) iter.Seq2[*types.Comment, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.Comment], error) {
		return c.ListCommentsPage(ctx, entityId, request, ops...)
	})
}

// ListCommentsPage returns one page of the comments listed by ListComments.
func (c *CommentClient) ListCommentsPage(ctx context.Context, entityId string, request types.PageRequest, ops ...func(options *CommentListOptions)) (types.Page[types.Comment], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, c.listCommentsLoader(entityId, &options), commentEdge)
}

func (c *CommentClient) listCommentsLoader(entityId string, options *CommentListOptions) internal.PageLoader[types.CommentConnectionEdgesCommentEdge] {
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.CommentConnectionEdgesCommentEdge, error) {
		output, err := schema.ListComments(ctx, c.client, entityId, cursor, new(limit), options.orderOrDefault())
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := output.Comments.(type) {
		case *schema.ListCommentsCommentsCommentConnection:
			return &response.PageInfo.PageInfo, response.Edges, nil
		case *schema.ListCommentsCommentsNotFoundError:
			return nil, nil, types.NewErrNotFound(entityId, response.Typename, response.Message)
		case *schema.ListCommentsCommentsPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("listComments", response.Message)
		case *schema.ListCommentsCommentsInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
		}
	}
}

// ListCommentThread returns the replies to the comment of the entity.
// It returns types.ErrNotFound when the comment does not belong to the entity.
// To close the iterator ensure to cancel the context.
func (c *CommentClient) ListCommentThread(ctx context.Context, entityId string, commentId string, ops ...func(options *CommentListOptions)) iter.Seq2[*types.Comment, error] {
	return internal.Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[types.Comment], error) {
		return c.ListCommentThreadPage(ctx, entityId, commentId, request, ops...)
	})
}

// ListCommentThreadPage returns one page of the replies listed by ListCommentThread.
func (c *CommentClient) ListCommentThreadPage(ctx context.Context, entityId string, commentId string, request types.PageRequest, ops ...func(options *CommentListOptions)) (types.Page[types.Comment], error) {
	options := applyOptions(ops)

	return internal.FetchPage(ctx, request, c.listCommentThreadLoader(entityId, commentId, &options), commentEdge)
}

func (c *CommentClient) listCommentThreadLoader(entityId string, commentId string, options *CommentListOptions) internal.PageLoader[types.CommentConnectionEdgesCommentEdge] {
	return func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []types.CommentConnectionEdgesCommentEdge, error) {
		output, err := schema.ListCommentThread(ctx, c.client, commentId, cursor, new(limit), options.orderOrDefault())
		if err != nil {
			return nil, nil, types.NewErrClient(err)
		}

		switch response := output.Comment.(type) {
		case *schema.ListCommentThreadComment:
			if response.EntityId != entityId {
				return nil, nil, types.NewErrNotFound(commentId, response.Typename, fmt.Sprintf("comment %s does not belong to %s", commentId, entityId))
			}

			return threadConnection(commentId, response.Thread)
		case *schema.ListCommentThreadCommentNotFoundError:
			return nil, nil, types.NewErrNotFound(commentId, response.Typename, response.Message)
		case *schema.ListCommentThreadCommentPermissionDeniedError:
			return nil, nil, types.NewErrPermissionDenied("listCommentThread", response.Message)
		case *schema.ListCommentThreadCommentInvalidInputError:
			return nil, nil, types.NewErrInvalidInput(response.Message)
		default:
			return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
		}
	}
}

func threadConnection(commentId string, thread schema.ListCommentThreadCommentThreadCommentConnectionResult) (*types.PageInfo, []types.CommentConnectionEdgesCommentEdge, error) {
	switch response := thread.(type) {
	case *schema.ListCommentThreadCommentThreadCommentConnection:
		return &response.PageInfo.PageInfo, response.Edges, nil
	case *schema.ListCommentThreadCommentThreadNotFoundError:
		return nil, nil, types.NewErrNotFound(commentId, response.Typename, response.Message)
	case *schema.ListCommentThreadCommentThreadPermissionDeniedError:
		return nil, nil, types.NewErrPermissionDenied("listCommentThread", response.Message)
	case *schema.ListCommentThreadCommentThreadInvalidInputError:
		return nil, nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

func commentEdge(edge *types.CommentConnectionEdgesCommentEdge) (*string, *schema.Comment, error) {
	if edge.Node == nil {
		return edge.Cursor, nil, nil
	}

	return edge.Cursor, &edge.Node.Comment, nil
}

// CreateComment adds a comment to an entity, or a reply when input.ThreadId is set.
func (c *CommentClient) CreateComment(ctx context.Context, input types.CommentInput) (*types.Comment, error) {
	result, err := schema.CreateComment(ctx, c.client, input)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.CreateComment.(type) {
	case *schema.CreateCommentCreateComment:
		return &response.Comment, nil
	case *schema.CreateCommentCreateCommentNotFoundError:
		return nil, types.NewErrNotFound(input.EntityId, response.Typename, response.Message)
	case *schema.CreateCommentCreateCommentPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("createComment", response.Message)
	case *schema.CreateCommentCreateCommentInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

// UpdateComment changes the message of a comment. Only the author can change a plain user comment.
func (c *CommentClient) UpdateComment(ctx context.Context, input types.CommentUpdateInput) (*types.Comment, error) {
	result, err := schema.UpdateComment(ctx, c.client, input)
	if err != nil {
		return nil, types.NewErrClient(err)
	}

	switch response := result.UpdateComment.(type) {
	case *schema.UpdateCommentUpdateComment:
		return &response.Comment, nil
	case *schema.UpdateCommentUpdateCommentNotFoundError:
		return nil, types.NewErrNotFound(input.Id, response.Typename, response.Message)
	case *schema.UpdateCommentUpdateCommentPermissionDeniedError:
		return nil, types.NewErrPermissionDenied("updateComment", response.Message)
	case *schema.UpdateCommentUpdateCommentInvalidInputError:
		return nil, types.NewErrInvalidInput(response.Message)
	default:
		return nil, fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}

// DeleteComment deletes a comment. Only the author can delete a plain user comment.
// It removes only that comment: its replies stay, but no list shows them.
func (c *CommentClient) DeleteComment(ctx context.Context, id string) error {
	result, err := schema.DeleteComment(ctx, c.client, id)
	if err != nil {
		return types.NewErrClient(err)
	}

	switch response := result.DeleteComment.(type) {
	case *schema.DeleteCommentDeleteComment:
		if !response.Success {
			return types.NewErrInvalidInput("the comment was not deleted")
		}

		return nil
	case *schema.DeleteCommentDeleteCommentNotFoundError:
		return types.NewErrNotFound(id, response.Typename, response.Message)
	case *schema.DeleteCommentDeleteCommentPermissionDeniedError:
		return types.NewErrPermissionDenied("deleteComment", response.Message)
	case *schema.DeleteCommentDeleteCommentInvalidInputError:
		return types.NewErrInvalidInput(response.Message)
	default:
		return fmt.Errorf("unexpected type '%T': %w", response, types.ErrUnknownType)
	}
}
