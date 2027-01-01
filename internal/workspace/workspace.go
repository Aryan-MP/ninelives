// Package workspace holds a job's files. Every owner of a job gets its own fresh
// folder, so a worker that wakes up late can't touch the new owner's files.
package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
)

// MaxBytes limits the size of one workspace, packed or unpacked.
const MaxBytes = 32 << 20

// Workspace is a folder that file operations can't leave, not by "..", not by an
// absolute path and not through a symlink: os.Root enforces it.
type Workspace struct {
	dir  string
	root *os.Root
}

// New makes an empty workspace under parent.
func New(parent, name string) (*Workspace, error) {
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(parent, name+"-")
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Workspace{dir: dir, root: root}, nil
}

// Sweep deletes folders left by earlier owners. Failing to is harmless.
func Sweep(parent, prefix string) {
	old, _ := filepath.Glob(filepath.Join(parent, prefix+"*"))
	for _, dir := range old {
		_ = os.RemoveAll(dir)
	}
}

// Remove deletes the folder.
func (w *Workspace) Remove() error {
	return errors.Join(w.root.Close(), os.RemoveAll(w.dir))
}

func (w *Workspace) Read(name string) (string, error) {
	f, err := w.root.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxBytes))
	return string(b), err
}

func (w *Workspace) Write(name, text string) error { return w.put(name, text, os.O_TRUNC) }

func (w *Workspace) Append(name, text string) error { return w.put(name, text, os.O_APPEND) }

func (w *Workspace) put(name, text string, flag int) error {
	if d := path.Dir(name); d != "." {
		if err := w.root.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	f, err := w.root.OpenFile(name, os.O_CREATE|os.O_WRONLY|flag, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(text)
	return errors.Join(err, f.Close())
}

// Pack copies the workspace into one blob. It refuses anything but plain files and
// folders instead of leaving something out silently.
func (w *Workspace) Pack() ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	var total int64
	err := fs.WalkDir(w.root.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || name == "." {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() && !info.IsDir() {
			return fmt.Errorf("can't save %s: not a plain file", name)
		}
		if total += info.Size(); total > MaxBytes {
			return fmt.Errorf("workspace is larger than %d bytes", MaxBytes)
		}
		h := &tar.Header{Name: name, Mode: int64(info.Mode().Perm()), Typeflag: tar.TypeDir}
		if info.Mode().IsRegular() {
			h.Typeflag, h.Size = tar.TypeReg, info.Size()
		}
		if err := tw.WriteHeader(h); err != nil || info.IsDir() {
			return err
		}
		f, err := w.root.Open(filepath.FromSlash(name))
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.CopyN(tw, f, info.Size())
		return err
	})
	if err = errors.Join(err, tw.Close(), gz.Close()); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Unpack restores a blob made by Pack into this (empty) workspace.
func (w *Workspace) Unpack(blob []byte) error {
	return walk(blob, func(h *tar.Header, r io.Reader) error {
		if h.Typeflag == tar.TypeDir {
			return w.root.MkdirAll(h.Name, fs.FileMode(h.Mode).Perm())
		}
		f, err := w.root.OpenFile(h.Name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fs.FileMode(h.Mode).Perm())
		if err != nil {
			return err
		}
		_, err = io.Copy(f, r)
		return errors.Join(err, f.Close())
	})
}

// Files reads a blob made by Pack without touching the disk.
func Files(blob []byte) (map[string]string, error) {
	out := map[string]string{}
	if blob == nil {
		return out, nil
	}
	err := walk(blob, func(h *tar.Header, r io.Reader) error {
		if h.Typeflag != tar.TypeReg {
			return nil
		}
		b, err := io.ReadAll(r)
		out[h.Name] = string(b)
		return err
	})
	return out, err
}

func walk(blob []byte, fn func(*tar.Header, io.Reader) error) error {
	gz, err := gzip.NewReader(bytes.NewReader(blob))
	if err != nil {
		return err
	}
	tr := tar.NewReader(io.LimitReader(gz, 2*MaxBytes))
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir {
			return fmt.Errorf("unexpected entry %s in checkpoint", h.Name)
		}
		if err := fn(h, tr); err != nil {
			return err
		}
	}
}
