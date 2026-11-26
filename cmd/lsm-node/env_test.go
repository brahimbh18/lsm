package main

import (
	"flag"
	"testing"
	"time"
)

func TestEnvironmentSetsFlagsAndTheCommandLineWins(t *testing.T) {
	flags := flag.NewFlagSet("lsm-node", flag.ContinueOnError)
	id := flags.Uint64("id", 0, "")
	dataDir := flags.String("data-dir", "./node-data", "")
	tick := flags.Duration("tick", 100*time.Millisecond, "")
	join := flags.Bool("join", false, "")
	env := map[string]string{"LSM_ID": "3", "LSM_DATA_DIR": "/var/lib/lsm", "LSM_TICK": "50ms", "LSM_JOIN": "true"}
	if err := applyEnv(flags, func(name string) string { return env[name] }); err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--data-dir", "/override"}); err != nil {
		t.Fatal(err)
	}
	if *id != 3 || *dataDir != "/override" || *tick != 50*time.Millisecond || !*join {
		t.Fatalf("id=%d data-dir=%q tick=%v join=%v", *id, *dataDir, *tick, *join)
	}
}

func TestBadEnvironmentValueIsAnError(t *testing.T) {
	flags := flag.NewFlagSet("lsm-node", flag.ContinueOnError)
	flags.Uint64("id", 0, "")
	err := applyEnv(flags, func(name string) string { return map[string]string{"LSM_ID": "three"}[name] })
	if err == nil {
		t.Fatal("LSM_ID=three was accepted")
	}
}
