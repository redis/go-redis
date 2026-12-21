package redis

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

// TestFTAggregateOffsetRequiresLimit verifies that an offset without a limit
// is rejected instead of being silently dropped when the deprecated
// LimitOffset field defines the page. FT.AGGREGATE has no default page size
// (unlike FT.SEARCH), and the server cannot skip rows while returning the
// rest, so the client must not synthesize LIMIT <offset> 10. A LIMIT step in
// Steps still supplies the page, so a leftover LimitOffset there stays valid.
func TestFTAggregateOffsetRequiresLimit(t *testing.T) {
	invalid := []struct {
		name    string
		options *FTAggregateOptions
	}{
		{name: "offset_only", options: &FTAggregateOptions{LimitOffset: 5}},
		{name: "offset_negative_limit", options: &FTAggregateOptions{LimitOffset: 5, Limit: -1}},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := FTAggregateQuery("*", tt.options); err == nil || !strings.Contains(err.Error(), "LimitOffset requires a positive Limit") {
				t.Fatalf("FTAggregateQuery error = %v, want LimitOffset validation error", err)
			}
			cmd := captureCmdable(new(Cmder)).FTAggregateWithArgs(context.Background(), "idx", "*", tt.options)
			if err := cmd.Err(); err == nil || !strings.Contains(err.Error(), "LimitOffset requires a positive Limit") {
				t.Fatalf("FTAggregateWithArgs error = %v, want LimitOffset validation error", err)
			}
		})
	}

	valid := []struct {
		name    string
		options *FTAggregateOptions
		want    []interface{}
	}{
		{name: "offset_and_limit", options: &FTAggregateOptions{LimitOffset: 5, Limit: 10}, want: []interface{}{"*", "LIMIT", 5, 10, "DIALECT", 2}},
		{
			name: "steps_limit_with_leftover_offset",
			options: &FTAggregateOptions{
				Steps:       []FTAggregateStep{{Limit: &FTAggregateLimit{Offset: 2, Num: 3}}},
				LimitOffset: 5,
			},
			want: []interface{}{"*", "LIMIT", 2, 3, "DIALECT", 2},
		},
		{name: "zero_offset_with_limit", options: &FTAggregateOptions{LimitOffset: 0, Limit: 10}, want: []interface{}{"*", "LIMIT", 0, 10, "DIALECT", 2}},
		{name: "no_limit", options: &FTAggregateOptions{}, want: []interface{}{"*", "DIALECT", 2}},
		{name: "builder_default_offset", options: &FTAggregateOptions{LimitOffset: -1}, want: []interface{}{"*", "DIALECT", 2}},
	}
	for _, tt := range valid {
		t.Run(tt.name, func(t *testing.T) {
			got, err := FTAggregateQuery("*", tt.options)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual([]interface{}(got), tt.want) {
				t.Errorf("FTAggregateQuery args mismatch\n got: %#v\nwant: %#v", got, tt.want)
			}
			cmd := captureCmdable(new(Cmder)).FTAggregateWithArgs(context.Background(), "idx", "*", tt.options)
			if want := append([]interface{}{"FT.AGGREGATE", "idx"}, tt.want...); !reflect.DeepEqual(cmd.Args(), want) {
				t.Errorf("FTAggregateWithArgs args mismatch\n got: %#v\nwant: %#v", cmd.Args(), want)
			}
		})
	}
}
