package main

import (
	"testing"
	"time"

	"github.com/zalfyputra/topup-engine/internal/outbox"
)

func TestRelayConfigDefaults(t *testing.T) {
	t.Setenv("OUTBOX_MAX_ATTEMPTS", "")
	t.Setenv("OUTBOX_BASE_BACKOFF", "")
	cfg, err := relayConfig()
	if err != nil || cfg != outbox.DefaultConfig {
		t.Fatalf("got %+v, %v; want defaults", cfg, err)
	}
}

func TestRelayConfigFromEnv(t *testing.T) {
	t.Setenv("OUTBOX_MAX_ATTEMPTS", "3")
	t.Setenv("OUTBOX_BASE_BACKOFF", "500ms")
	cfg, err := relayConfig()
	if err != nil || cfg.MaxAttempts != 3 || cfg.BaseBackoff != 500*time.Millisecond {
		t.Fatalf("got %+v, %v", cfg, err)
	}
}

func TestRelayConfigRejectsInvalid(t *testing.T) {
	for _, env := range [][2]string{
		{"OUTBOX_MAX_ATTEMPTS", "0"}, {"OUTBOX_MAX_ATTEMPTS", "x"},
		{"OUTBOX_BASE_BACKOFF", "1"}, {"OUTBOX_BASE_BACKOFF", "-1s"},
	} {
		t.Setenv("OUTBOX_MAX_ATTEMPTS", "")
		t.Setenv("OUTBOX_BASE_BACKOFF", "")
		t.Setenv(env[0], env[1])
		if _, err := relayConfig(); err == nil {
			t.Errorf("%s=%q: no error", env[0], env[1])
		}
	}
}
