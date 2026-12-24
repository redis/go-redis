package redis

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestGeoSearchShapeArgs(t *testing.T) {
	ctx := context.Background()
	c := cmdable(func(context.Context, Cmder) error { return nil })
	tests := []struct {
		name  string
		query GeoSearchQuery
		want  []interface{}
	}{
		{
			name:  "zero_radius_with_unit",
			query: GeoSearchQuery{RadiusUnit: "m"},
			want:  []interface{}{"byradius", float64(0), "m"},
		},
		{
			name:  "positive_radius_with_default_unit",
			query: GeoSearchQuery{Radius: 5},
			want:  []interface{}{"byradius", float64(5), "km"},
		},
		{
			name:  "box",
			query: GeoSearchQuery{BoxWidth: 10, BoxHeight: 20, BoxUnit: "m"},
			want:  []interface{}{"bybox", float64(10), float64(20), "m"},
		},
		{
			name:  "zero_box_with_unit",
			query: GeoSearchQuery{BoxUnit: "m"},
			want:  []interface{}{"bybox", float64(0), float64(0), "m"},
		},
		{
			name: "default_shape",
			want: []interface{}{"bybox", float64(0), float64(0), "km"},
		},
		{
			name:  "box_width_with_radius_unit",
			query: GeoSearchQuery{RadiusUnit: "m", BoxWidth: 10},
			want:  []interface{}{"bybox", float64(10), float64(0), "km"},
		},
		{
			name:  "box_height_with_radius_unit",
			query: GeoSearchQuery{RadiusUnit: "m", BoxHeight: 20},
			want:  []interface{}{"bybox", float64(0), float64(20), "km"},
		},
		{
			name:  "box_unit_with_radius_unit",
			query: GeoSearchQuery{RadiusUnit: "m", BoxUnit: "ft"},
			want:  []interface{}{"bybox", float64(0), float64(0), "ft"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := tt.query
			q.Member = "center"
			wantSearch := append([]interface{}{"geosearch", "key", "frommember", "center"}, tt.want...)
			wantStore := append([]interface{}{"geosearchstore", "dst", "key", "frommember", "center"}, tt.want...)
			commands := []struct {
				name string
				cmd  Cmder
				want []interface{}
			}{
				{"GeoSearch", c.GeoSearch(ctx, "key", &q), wantSearch},
				{"GeoSearchLocation", c.GeoSearchLocation(ctx, "key", &GeoSearchLocationQuery{GeoSearchQuery: q}), wantSearch},
				{"GeoSearchStore", c.GeoSearchStore(ctx, "key", "dst", &GeoSearchStoreQuery{GeoSearchQuery: q}), wantStore},
			}
			for _, command := range commands {
				t.Run(command.name, func(t *testing.T) {
					if got := command.cmd.Args(); !reflect.DeepEqual(got, command.want) {
						t.Errorf("args = %v, want %v", got, command.want)
					}
				})
			}
		})
	}
}

// A pipelined or autopipelined command is built when it is queued and its
// reply is read later. Changing the caller's query in between must not change
// how the reply is parsed.
func TestGeoCmdsParseReplyWithQueuedFlags(t *testing.T) {
	// Two entries, each [name, dist]: the reply to a WITHDIST query.
	const withDistReply = "*2\r\n" +
		"*2\r\n$7\r\nCatania\r\n$7\r\n56.4413\r\n" +
		"*2\r\n$7\r\nPalermo\r\n$8\r\n190.4424\r\n"

	t.Run("GeoLocationCmd", func(t *testing.T) {
		q := &GeoRadiusQuery{Radius: 200, Unit: "km", WithDist: true}
		cmd := NewGeoLocationCmd(context.Background(), q, "georadius", "Sicily", 15, 37)
		q.WithDist, q.WithCoord = false, true

		if err := cmd.readReply(proto.NewReader(strings.NewReader(withDistReply))); err != nil {
			t.Fatalf("readReply: %v", err)
		}
		if got := cmd.Val(); len(got) != 2 || got[0].Dist != 56.4413 || got[1].Dist != 190.4424 {
			t.Fatalf("got %+v", got)
		}
	})

	t.Run("GeoSearchLocationCmd", func(t *testing.T) {
		q := &GeoSearchLocationQuery{
			GeoSearchQuery: GeoSearchQuery{Member: "Catania", Radius: 200},
			WithDist:       true,
		}
		cmd := NewGeoSearchLocationCmd(context.Background(), q, "geosearch", "Sicily")
		q.WithDist, q.WithCoord = false, true

		if err := cmd.readReply(proto.NewReader(strings.NewReader(withDistReply))); err != nil {
			t.Fatalf("readReply: %v", err)
		}
		if got := cmd.Val(); len(got) != 2 || got[0].Dist != 56.4413 || got[1].Dist != 190.4424 {
			t.Fatalf("got %+v", got)
		}
	})
}
