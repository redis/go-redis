package redis

import (
	"context"
	"errors"
	"testing"
)

// A command submitted with an already canceled context is not sent and
// returns the context error, as Client.Process does; a write leaves no
// write-barrier registration behind. Covers both faces
// and the pipeline entry points.
func TestAPCanceledContextNotSent(t *testing.T) {
	type path struct {
		name string
		run  func(ctx context.Context, ap *AutoPipeliner) error
	}
	paths := []path{
		{"Set", func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.Set(ctx, "k", "v2", 0).Err()
		}},
		{"Get", func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.Get(ctx, "k").Err()
		}},
		{"Do", func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.Do(ctx, "set", "k", "v2").Err()
		}},
		{"Pipelined", func(ctx context.Context, ap *AutoPipeliner) error {
			_, err := ap.Pipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		}},
		{"TxPipelined", func(ctx context.Context, ap *AutoPipeliner) error {
			_, err := ap.TxPipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		}},
		{"Watch", func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.Watch(ctx, func(tx *Tx) error {
				_, err := tx.TxPipelined(ctx, func(p Pipeliner) error {
					p.Set(ctx, "k", "v2", 0)
					return nil
				})
				return err
			}, "k")
		}},
		{"FDPipelined", func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.FDPipelined(ctx, []Cmder{NewStatusCmd(ctx, "set", "k", "v2")})
		}},
	}
	for _, m := range apBarrierModes {
		for _, p := range paths {
			t.Run(m.name+"/"+p.name, func(t *testing.T) {
				s := newCSCFaultServer(t)
				c, lc := newBarrierTestClient(t, s)
				ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
				if err := ap.Set(context.Background(), "k", "v1", 0).Err(); err != nil {
					t.Fatal(err)
				}
				sets, gets := s.Count("set"), s.Count("get")
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if err := p.run(ctx, ap); !errors.Is(err, context.Canceled) {
					t.Fatalf("err = %v, want context.Canceled", err)
				}
				if s.Count("set") != sets || s.Count("get") != gets {
					t.Fatalf("a command with a canceled context reached the server")
				}
				if v, _ := s.Value("k"); v != "v1" {
					t.Fatalf("server value %q, want v1", v)
				}
				waitReleased(t, lc)
			})
		}
	}
}
