package cli

import (
	"context"
	"errors"
	"sync"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// The user and role statements in this file still speak ringclient. The session's
// connection is the hoarddb-go driver, so the users go over a second connection to the same node,
// dialled on the first user statement and closed with the session.

// RingUsers is the part of a ringclient.Client the user and role statements use. A new
// password is handed to CreateUser or AlterUser, which derive the credential in this process
// and send only that.
type RingUsers interface {
	// CreateUser creates an account; expectDropSeq is the DropSeq of the user list read before it.
	CreateUser(ctx context.Context, name, password string, roles []ringclient.UserGrant, expectDropSeq int64, options ...ringclient.CallOption) (ringclient.UserResult, error)
	// AlterUser changes an account's password, enabled flag or whole role list.
	AlterUser(ctx context.Context, name string, change ringclient.UserChange, options ...ringclient.CallOption) (ringclient.UserResult, error)
	// DropUser removes an account.
	DropUser(ctx context.Context, name string, expectSeq *int64, options ...ringclient.CallOption) (ringclient.UserResult, error)
	// GrantRole adds one grant.
	GrantRole(ctx context.Context, name string, grant ringclient.UserGrant, expectSeq *int64, options ...ringclient.CallOption) (ringclient.UserResult, error)
	// RevokeRole removes one grant.
	RevokeRole(ctx context.Context, name string, grant ringclient.UserGrant, expectSeq *int64, options ...ringclient.CallOption) (ringclient.UserResult, error)
	// ShowUsers lists the accounts with the store's revision and drop fence.
	ShowUsers(ctx context.Context) (ringclient.UserList, error)
	// DescribeUser reads one account and the drop fence.
	DescribeUser(ctx context.Context, name string) (ringclient.UserDescription, error)
	// PasswordMinLength is the server's minimum new password length, as it reported at login.
	PasswordMinLength() int
}

// ringUsersClient is what the users link holds: the user methods and the connection to close.
type ringUsersClient interface {
	RingUsers
	Close() error
}

// ringUsersLink dials the ringclient connection of the user statements on first use and keeps it. A
// failed dial is not kept, so the next user statement dials again.
type ringUsersLink struct {
	dial   func(ctx context.Context) (ringUsersClient, error)
	mu     sync.Mutex
	client ringUsersClient
}

// newRingUsersLink returns a link that calls dial when a user statement needs the connection.
func newRingUsersLink(dial func(ctx context.Context) (ringUsersClient, error)) *ringUsersLink {
	return &ringUsersLink{dial: dial}
}

// get returns the open connection, dialling it if there is none.
func (l *ringUsersLink) get(ctx context.Context) (ringUsersClient, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.client != nil {
		return l.client, nil
	}
	client, err := l.dial(ctx)
	if err != nil {
		return nil, err
	}
	l.client = client
	return client, nil
}

// Close closes the connection if one was dialled. It is safe to call twice.
func (l *ringUsersLink) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.client == nil {
		return nil
	}
	client := l.client
	l.client = nil
	return client.Close()
}

// errNoUsersLink is what a session built without a users link says to a user statement.
var errNoUsersLink = errors.New("this session has no connection for user statements. Start it with 'hoarddb' and a user name and password")

// usersClient returns the connection the user statements run on.
func (c ringConnection) usersClient(ctx context.Context) (ringUsersClient, error) {
	if c.users == nil {
		return nil, errNoUsersLink
	}
	return c.users.get(ctx)
}

// CreateUser creates an account.
func (c ringConnection) CreateUser(ctx context.Context, name, password string, roles []ringclient.UserGrant, expectDropSeq int64, options ...ringclient.CallOption) (ringclient.UserResult, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserResult{}, err
	}
	return client.CreateUser(ctx, name, password, roles, expectDropSeq, options...)
}

// AlterUser changes an account.
func (c ringConnection) AlterUser(ctx context.Context, name string, change ringclient.UserChange, options ...ringclient.CallOption) (ringclient.UserResult, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserResult{}, err
	}
	return client.AlterUser(ctx, name, change, options...)
}

// DropUser removes an account.
func (c ringConnection) DropUser(ctx context.Context, name string, expectSeq *int64, options ...ringclient.CallOption) (ringclient.UserResult, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserResult{}, err
	}
	return client.DropUser(ctx, name, expectSeq, options...)
}

// GrantRole adds one grant.
func (c ringConnection) GrantRole(ctx context.Context, name string, grant ringclient.UserGrant, expectSeq *int64, options ...ringclient.CallOption) (ringclient.UserResult, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserResult{}, err
	}
	return client.GrantRole(ctx, name, grant, expectSeq, options...)
}

// RevokeRole removes one grant.
func (c ringConnection) RevokeRole(ctx context.Context, name string, grant ringclient.UserGrant, expectSeq *int64, options ...ringclient.CallOption) (ringclient.UserResult, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserResult{}, err
	}
	return client.RevokeRole(ctx, name, grant, expectSeq, options...)
}

// ShowUsers lists the accounts.
func (c ringConnection) ShowUsers(ctx context.Context) (ringclient.UserList, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserList{}, err
	}
	return client.ShowUsers(ctx)
}

// DescribeUser reads one account.
func (c ringConnection) DescribeUser(ctx context.Context, name string) (ringclient.UserDescription, error) {
	client, err := c.usersClient(ctx)
	if err != nil {
		return ringclient.UserDescription{}, err
	}
	return client.DescribeUser(ctx, name)
}

// ringclientFailure reads a refusal of the users link: a *ringclient.Error keeps its code,
// text and exit status. It returns nil for anything else, which ringFailure classifies by text.
func ringclientFailure(err error) *RingError {
	var refusal *ringclient.Error
	if errors.As(err, &refusal) {
		return &RingError{Code: refusal.Code.String(), Message: refusal.Message, Exit: refusal.Code.Exit(), Err: err}
	}
	return nil
}

// ringclientDecls converts the declaration the session infers (driver types) for ingest, which
// still creates its bucket over ringclient. The two struct types are field-identical, but
// Go cannot convert the nested aggregate slices.
func ringclientDecls(fields []ring.FieldDecl) []ringclient.FieldDecl {
	declared := make([]ringclient.FieldDecl, len(fields))
	for i, field := range fields {
		declared[i] = ringclient.FieldDecl{Name: field.Name, Type: field.Type, ExpirePath: field.ExpirePath, Of: field.Of}
		for _, aggregate := range field.Aggregates {
			declared[i].Aggregates = append(declared[i].Aggregates, ringclient.AggregateDecl{Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By})
		}
	}
	return declared
}
