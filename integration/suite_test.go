//go:build integration || (end2end && docker)

package integration

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if err := os.Chdir(".."); err != nil {
		fmt.Printf("could not change dir: %v\n", err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}
