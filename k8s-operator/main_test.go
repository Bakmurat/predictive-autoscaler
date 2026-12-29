package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// TestMain is the operator's main() when a test starts this binary again as /manager.
func TestMain(m *testing.M) {
	if os.Getenv("TEST_AS_MANAGER") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// /manager check ... is not a second operator, nor is a slip in its name: whatever follows, it says one line and ends with 2 where there is nothing that it could read.
func TestTheCheckStartsNoOperator(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for args, want := range map[string]string{
		"check":                          "check: it takes the namespace and the name of one autoscaler. Type: /manager check ",
		"check --help":                   `check: "--help" is not the namespace and the name of an autoscaler. Type: /manager check `,
		"check --leader-elect=false web": "check: it takes the namespace and the name of one autoscaler. Type: /manager check ",
		"check shop/web-pa":              "check: there is no access to a Kubernetes API here (",
		"chek shop/web-pa":               `manager: "chek" is no command. There is one: /manager check <namespace>/<name>`,
		"--leader-elect false":           `manager: "false" is no command.`,
	} {
		cmd := exec.Command(exe, strings.Fields(args)...)
		cmd.Env = []string{"TEST_AS_MANAGER=1", "KUBECONFIG=/dev/null", "HOME=" + t.TempDir()}
		var out, problems strings.Builder
		cmd.Stdout, cmd.Stderr = &out, &problems
		_ = cmd.Run() // its exit code is below
		if code := cmd.ProcessState.ExitCode(); code != 2 || out.Len() != 0 || !strings.HasPrefix(problems.String(), want) || strings.Count(problems.String(), "\n") != 1 {
			t.Errorf("/manager %s: exit code %d, %q, %q", args, code, out.String(), problems.String())
		}
	}
}
