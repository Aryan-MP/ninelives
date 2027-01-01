package workspace

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fresh(t *testing.T) *Workspace {
	t.Helper()
	w, err := New(t.TempDir(), "ws")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Remove() })
	return w
}

func TestNothingOutsideTheFolder(t *testing.T) {
	w := fresh(t)
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(secret), filepath.Join(w.dir, "link")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{secret, "../x", "a/../../x", "link/secret", "link/new"} {
		if text, err := w.Read(name); err == nil {
			t.Errorf("read %s: %q", name, text)
		}
		if err := w.Write(name, "x"); err == nil {
			t.Errorf("wrote %s", name)
		}
	}
	if b, _ := os.ReadFile(secret); string(b) != "s" {
		t.Error("the file outside was changed")
	}
	if _, err := w.Pack(); err == nil || !strings.Contains(err.Error(), "link") {
		t.Errorf("packing a symlink gave %v, want an error that names it", err)
	}
}

func TestPackAndUnpack(t *testing.T) {
	a, b := fresh(t), fresh(t)
	for name, text := range map[string]string{"x.txt": "one\n", "deep/er/y": "", "deep/z": strings.Repeat("z", 100_000)} {
		if err := a.Write(name, text); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Append("x.txt", "two\n"); err != nil {
		t.Fatal(err)
	}
	blob, err := a.Pack()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Unpack(blob); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Read("x.txt"); err != nil || got != "one\ntwo\n" {
		t.Errorf("x.txt is %q, %v", got, err)
	}
	files, err := Files(blob)
	if err != nil || len(files) != 3 || len(files["deep/z"]) != 100_000 {
		t.Errorf("Files gave %d files, %v", len(files), err)
	}
}

func TestPackRefusesTooMuch(t *testing.T) {
	w := fresh(t)
	if err := w.Write("big", strings.Repeat("x", MaxBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Pack(); err == nil {
		t.Error("a workspace over the limit was packed")
	}
}
