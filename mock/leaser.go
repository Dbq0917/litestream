package mock

import (
	"context"

	"github.com/benbjohnson/litestream"
)

var _ litestream.Leaser = (*Leaser)(nil)

type Leaser struct {
	TypeFunc         func() string
	AcquireLeaseFunc func(ctx context.Context) (*litestream.Lease, error)
	RenewLeaseFunc   func(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error)
	ReleaseLeaseFunc func(ctx context.Context, lease *litestream.Lease) error
}

func (l *Leaser) Type() string {
	if l.TypeFunc != nil {
		return l.TypeFunc()
	}
	return "mock"
}

func (l *Leaser) AcquireLease(ctx context.Context) (*litestream.Lease, error) {
	return l.AcquireLeaseFunc(ctx)
}

func (l *Leaser) RenewLease(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
	return l.RenewLeaseFunc(ctx, lease)
}

func (l *Leaser) ReleaseLease(ctx context.Context, lease *litestream.Lease) error {
	return l.ReleaseLeaseFunc(ctx, lease)
}
