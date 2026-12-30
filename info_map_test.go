package redis

import (
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestInfoMapFields(t *testing.T) {
	const info = "# Modules\r\n" +
		"module:name=search,ver=80200,options=[],args=[a:b,c]\r\n" +
		"module:name=bf,ver=80200,options=[]\r\n" +
		"module:name=incomplete\r\n" +
		"module:name=missing,\r\n" +
		"\r\n# Replication\r\nmaster_host:2001:db8::1\r\n"
	cmd := NewInfoCmd(t.Context(), "info")
	if err := cmd.readReply(proto.NewReader(strings.NewReader(commandInfoTestBulk(info)))); err != nil {
		t.Fatal(err)
	}
	if got := cmd.Val()["Modules"]; len(got) != 2 ||
		got["search"] != "ver=80200,options=[],args=[a:b,c]" ||
		got["bf"] != "ver=80200,options=[]" {
		t.Errorf("unexpected modules: %v", got)
	}
	if got := cmd.Item("Replication", "master_host"); got != "2001:db8::1" {
		t.Errorf("unexpected master_host: %q", got)
	}
}

func BenchmarkInfoMapFields(b *testing.B) {
	const info = "# Stats\r\ntotal_commands_processed:1234\r\ninstantaneous_ops_per_sec:123\r\n"
	const modules = "# Modules\r\n" +
		"module:name=search,ver=80200,options=[],args=[]\r\n" +
		"module:name=bf,ver=80200,options=[],args=[]\r\n" +
		"module:name=ReJSON,ver=80200,options=[],args=[]\r\n" +
		"module:name=timeseries,ver=80200,options=[],args=[]\r\n"
	for _, tc := range []struct{ name, payload string }{
		{"Stats", info},
		{"StatsAndModules", info + modules},
	} {
		b.Run(tc.name, func(b *testing.B) {
			reply := commandInfoTestBulk(tc.payload)
			input := strings.NewReader(reply)
			rd := proto.NewReader(input)
			cmd := NewInfoCmd(b.Context(), "info")
			b.ReportAllocs()
			for b.Loop() {
				input.Reset(reply)
				rd.Reset(input)
				if err := cmd.readReply(rd); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
