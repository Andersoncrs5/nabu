package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestFanoutAndMinLevel(t *testing.T) {
	var all, infoOnly bytes.Buffer
	debugH := slog.NewTextHandler(&all, &slog.HandlerOptions{Level: slog.LevelDebug})
	infoH := MinLevel(slog.NewTextHandler(&infoOnly, &slog.HandlerOptions{Level: slog.LevelDebug}), slog.LevelInfo)

	log := slog.New(Fanout(debugH, infoH)).With("node_id", "n1")
	log.Debug("heartbeat")
	log.Info("became leader")

	if !strings.Contains(all.String(), "heartbeat") || !strings.Contains(all.String(), "became leader") {
		t.Errorf("debug handler missed records: %q", all.String())
	}
	if strings.Contains(infoOnly.String(), "heartbeat") {
		t.Errorf("MinLevel let a debug record through: %q", infoOnly.String())
	}
	if !strings.Contains(infoOnly.String(), "node_id=n1") {
		t.Errorf("WithAttrs not propagated: %q", infoOnly.String())
	}
}