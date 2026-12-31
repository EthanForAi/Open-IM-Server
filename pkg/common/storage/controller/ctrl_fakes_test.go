package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

var errCtrl = errors.New("dependency failed")

// ctrlTx runs the function like the real transaction and records how it ended.
type ctrlTx struct{ committed, rolledBack int }

func (f *ctrlTx) Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	if err := fn(ctx); err != nil {
		f.rolledBack++
		return err
	}
	f.committed++
	return nil
}

// ctrlLog records cache deletions. They only count after ChainExecDel, like in the real cache.
// Each entry reads "Method arg1 arg2".
type ctrlLog struct {
	pending, deleted []string
	execErr          error
}

func (l *ctrlLog) add(method string, args ...string) {
	l.pending = append(l.pending, strings.TrimSpace(method+" "+strings.Join(args, " ")))
}

func (l *ctrlLog) ChainExecDel(context.Context) error {
	if l.execErr != nil {
		return l.execErr
	}
	l.deleted = append(l.deleted, l.pending...)
	l.pending = nil
	return nil
}

// ctrlPage is a page request.
type ctrlPage struct{ number, show int32 }

func (p ctrlPage) GetPageNumber() int32 { return p.number }
func (p ctrlPage) GetShowNumber() int32 { return p.show }

// ctrlCalls records database writes as formatted strings and fails the named one.
type ctrlCalls struct {
	writes []string
	failAt string
}

func (c *ctrlCalls) write(name string, args ...any) error {
	if c.failAt == name {
		return errCtrl
	}
	c.writes = append(c.writes, strings.TrimSuffix(name+" "+fmt.Sprintln(args...), "\n"))
	return nil
}
