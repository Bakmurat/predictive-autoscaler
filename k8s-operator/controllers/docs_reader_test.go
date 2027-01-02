package controllers

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// reader follows the guides on a test's API server: their own commands, in a folder with the chart and a my-values.yaml.
type reader struct{ dir, kubeconfig, context string }

func newReader(t *testing.T, server *envtest.Environment) *reader {
	t.Helper()
	admin, err := server.AddUser(envtest.User{Name: "admin", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := admin.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := clientcmd.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	r := &reader{dir: t.TempDir(), context: loaded.CurrentContext}
	r.kubeconfig = filepath.Join(r.dir, "kubeconfig")
	charts, err := filepath.Abs(filepath.Join("..", "..", "charts"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(charts, filepath.Join(r.dir, "charts")); err != nil {
		t.Fatal(err)
	}
	r.write(t, "kubeconfig", string(raw))
	return r
}

func (r *reader) write(t *testing.T, name, text string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

// released is the chart as the guides install it. The tests take the one of the checkout: it is under test, and nothing here asks the internet.
var released = regexp.MustCompile(`oci://\S+/charts/predictive-autoscaler --version \S+`)

// try runs a command as it stands but for the chart and the placeholders, and returns what it printed.
func (r *reader) try(command string) (string, error) {
	command = released.ReplaceAllString(command, "<chart>")
	cmd := exec.Command("sh", "-c", strings.NewReplacer("<file>", r.kubeconfig, "<context>", r.context, "<chart>", "charts/predictive-autoscaler").Replace(command))
	cmd.Dir = r.dir
	cmd.Env = []string{"PATH=" + os.Getenv("KUBEBUILDER_ASSETS") + ":" + os.Getenv("PATH"), "HOME=" + r.dir}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (r *reader) run(t *testing.T, command string) string {
	t.Helper()
	out, err := r.try(command)
	if err != nil {
		t.Fatalf("%s\n%v: %s", command, err, out)
	}
	return out
}

// needTool skips a test without a program that the guides' commands use, or fails it in CI.
func needTool(t *testing.T, name string) {
	t.Helper()
	if _, err := exec.LookPath(name); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s is required in CI: %v", name, err)
		}
		t.Skipf("%s not found", name)
	}
}

func guide(t *testing.T, name string) string {
	t.Helper()
	page, err := os.ReadFile(filepath.Join("..", "..", "docs", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(page)
}

// upgradeSection is one section of docs/upgrading.md.
func upgradeSection(t *testing.T, heading string) string {
	t.Helper()
	_, section, found := strings.Cut(guide(t, "upgrading.md"), "\n## "+heading+"\n")
	if !found {
		t.Fatalf("docs/upgrading.md has no section %q", heading)
	}
	section, _, _ = strings.Cut(section, "\n## ")
	return section
}

var (
	shellBlock   = regexp.MustCompile("(?ms)^( *)```sh\n(.*?)^ *```$")
	shellCommand = regexp.MustCompile(`(?m)^(?:kubectl|helm|docker|echo|TAG=)`)
)

// command is the first command with marker in the sh blocks of a text, as it stands, also when it goes over several lines.
func command(t *testing.T, text, marker string) string {
	t.Helper()
	for _, m := range shellBlock.FindAllStringSubmatch(text, -1) {
		block := strings.TrimPrefix(strings.ReplaceAll("\n"+m[2], "\n"+m[1], "\n"), "\n")
		starts := append(shellCommand.FindAllStringIndex(block, -1), []int{len(block)})
		for i := range starts[:len(starts)-1] {
			if c := block[starts[i][0]:starts[i+1][0]]; strings.Contains(c, marker) {
				return c
			}
		}
	}
	t.Fatalf("no command with %q there", marker)
	return ""
}
