package util

import (
	"errors"
	"slices"
	"testing"
)

func TestCompensatingDuplicateAndMisdirectedMessage(t *testing.T) {
	var l PubSubDeliveryLedger
	a, b := l.Attempt("after", "one"), l.Attempt("after", "two")
	l.Receive("one", a) // a reply may arrive before SPUBLISH returns
	l.Receive("one", a)
	l.Result(a, 1, nil)
	l.Result(b, 1, nil)
	r := l.Report("after")
	if r.Complete() || r.Received != r.Published || !slices.Equal(r.Missing, []string{b}) || len(r.Duplicates) != 1 {
		t.Fatalf("compensating duplicate: %+v", r)
	}
	l.Receive("one", b)
	r = l.Report("after")
	if !slices.Equal(r.Missing, []string{b}) || len(r.Unexpected) != 1 {
		t.Fatalf("wrong channel: %+v", r)
	}
	c := l.Attempt("during", "three")
	l.Result(c, 0, errors.New("publish timed out"))
	if window := l.Report("during"); window.Attempts != 1 || window.Published != 0 || len(window.Errors) != 1 || len(window.Missing) != 0 {
		t.Fatalf("publish failure reported as loss: %+v", window)
	}
}
