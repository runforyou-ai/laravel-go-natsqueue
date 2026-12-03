package natsqueue

import (
	"strings"
	"testing"
	"time"
)

func TestEncodeQueueIsCollisionFreeAndSafe(t *testing.T) {
	t.Parallel()

	if got := encodeQueue("default"); got != "default" {
		t.Fatalf("encodeQueue(\"default\") = %q, want \"default\"", got)
	}
	if got := encodeQueue("high-priority"); got != "high-priority" {
		t.Fatalf("encodeQueue(\"high-priority\") = %q, want \"high-priority\"", got)
	}

	pairs := [][2]string{
		{"a.b", "a_b"},
		{"a.b", "a*b"},
		{"a>b", "a.b"},
		{"mail send", "mail_send"},
		{"q_default", "default"},
		{strings.Repeat("x", 150) + "-1", strings.Repeat("x", 150) + "-2"},
	}
	for _, pair := range pairs {
		a, b := encodeQueue(pair[0]), encodeQueue(pair[1])
		if a == b {
			t.Errorf("encodeQueue(%q) == encodeQueue(%q) == %q, want distinct tokens", pair[0], pair[1], a)
		}
		if strings.ContainsAny(a, ".*> \t\r\n") || strings.ContainsAny(b, ".*> \t\r\n") {
			t.Errorf("encoded tokens %q / %q contain forbidden subject characters", a, b)
		}
		if len(a) > maxTokenLength || len(b) > maxTokenLength {
			t.Errorf("encoded tokens exceed %d chars: %d / %d", maxTokenLength, len(a), len(b))
		}
	}
}

func TestScheduleAtRoundsUpToWholeSeconds(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 3, 10, 0, 0, 200_000_000, time.UTC)
	got := scheduleAt(base, 1500*time.Millisecond)
	want := time.Date(2026, 12, 3, 10, 0, 2, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("scheduleAt() = %s, want %s", got, want)
	}

	exact := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	if got := scheduleAt(exact, 2*time.Second); !got.Equal(exact.Add(2 * time.Second)) {
		t.Fatalf("scheduleAt(exact) = %s, want %s", got, exact.Add(2*time.Second))
	}
}

func TestRedactURL(t *testing.T) {
	t.Parallel()

	got := redactURL("nats://admin:s3cr3t@10.0.0.1:4222, nats://10.0.0.2:4222")
	want := "nats://***@10.0.0.1:4222,nats://10.0.0.2:4222"
	if got != want {
		t.Fatalf("redactURL() = %q, want %q", got, want)
	}
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	if err := DefaultConfig().Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() = %v, want nil", err)
	}

	invalid := Config{
		Connection:      "",
		Queue:           "",
		URL:             "",
		Stream:          "bad.stream",
		Replicas:        9,
		DuplicateWindow: -time.Second,
		BlockFor:        -time.Second,
	}
	err := invalid.Validate()
	if err == nil {
		t.Fatal("invalid.Validate() = nil, want error")
	}
	for _, want := range []string{"connection", "queue", "url", "stream", "replicas", "duplicate_window", "block_for"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Validate error %q does not mention %q", err.Error(), want)
		}
	}
}

func TestParseMajorMinor(t *testing.T) {
	t.Parallel()

	cases := []struct {
		version string
		ok      bool
		valid   bool
	}{
		{"2.15.0", true, true},
		{"2.15.4-RC.2", true, true},
		{"v2.16.0", true, true},
		{"2.14.9", true, false},
		{"2.12.0", true, false},
		{"invalid", false, false},
	}
	for _, tc := range cases {
		major, minor, ok := parseMajorMinor(tc.version)
		if ok != tc.ok {
			t.Errorf("parseMajorMinor(%q) ok = %v, want %v", tc.version, ok, tc.ok)
			continue
		}
		valid := ok && (major > minNATSMajor || (major == minNATSMajor && minor >= minNATSMinor))
		if valid != tc.valid {
			t.Errorf("version %q valid = %v, want %v", tc.version, valid, tc.valid)
		}
	}
}

func TestStaleDeadlineBlocksLateSettlement(t *testing.T) {
	t.Parallel()

	job := &reservedJob{
		queue:    "default",
		payload:  []byte(`{}`),
		attempts: 1,
		deadline: time.Now().Add(-time.Second),
	}

	if ok, err := job.Renew(t.Context()); ok || err != nil {
		t.Fatalf("Renew after deadline = (%t, %v), want (false, nil)", ok, err)
	}
	if ok, err := job.Delete(t.Context()); ok || err != nil {
		t.Fatalf("Delete after deadline = (%t, %v), want (false, nil)", ok, err)
	}
	if ok, err := job.Release(t.Context(), time.Second); ok || err != nil {
		t.Fatalf("Release after deadline = (%t, %v), want (false, nil)", ok, err)
	}
}

func TestParseAckDelivered(t *testing.T) {
	t.Parallel()

	cases := []struct {
		reply string
		want  int
	}{
		{"$JS.ACK.stream.consumer.3.10.2.1700000000.0", 3},
		{"$JS.ACK.domain.hash.stream.consumer.4.10.2.1700000000.0.tok", 4},
		{"$JS.ACK._.hash.stream.consumer.2.10.2.1700000000.0", 2},
		{"$JS.ACK.invalid", 1},
		{"", 1},
	}
	for _, tc := range cases {
		if got := parseAckDelivered(tc.reply); got != tc.want {
			t.Errorf("parseAckDelivered(%q) = %d, want %d", tc.reply, got, tc.want)
		}
	}
}
