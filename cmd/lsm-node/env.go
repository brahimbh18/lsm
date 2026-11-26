package main

import (
	"flag"
	"fmt"
	"strings"
)

// applyEnv sets every flag that has an environment variable LSM_<NAME>
// (upper case, "-" as "_"; for example LSM_DATA_DIR for --data-dir) to
// that value. Call it before flag parsing, so the command line wins. The
// password is also read from LSM_PASSWORD (see main).
func applyEnv(flags *flag.FlagSet, getenv func(string) string) error {
	var err error
	flags.VisitAll(func(f *flag.Flag) {
		value := getenv(envName(f.Name))
		if value == "" || err != nil {
			return
		}
		if setErr := f.Value.Set(value); setErr != nil {
			err = fmt.Errorf("%s: %w", envName(f.Name), setErr)
		}
	})
	return err
}

func envName(flagName string) string {
	return "LSM_" + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}
