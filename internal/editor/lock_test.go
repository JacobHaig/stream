//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package editor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// Run the second session in a separate process so a package mutex cannot
// make this test pass. Simulate a server exit between the two renames.
func TestEditorProcessLock(t *testing.T) {
	if folder := os.Getenv("STREAM_TEST_EDITOR_DIR"); folder != "" {
		root, err := os.OpenRoot(folder)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		if os.Getenv("STREAM_TEST_EDITOR_ACTION") == "probe" {
			other, err := root.Open(".")
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			if err := syscall.Flock(int(other.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
				t.Fatalf("project lock during deployment: %v", err)
			}
			return
		}
		lock, err := lockProject(root, true)
		if err != nil {
			t.Fatal(err)
		}
		files, err := readProject(root, "shop", "shop")
		if err != nil {
			t.Fatal(err)
		}
		document, err := files.document("shop")
		if err != nil {
			t.Fatal(err)
		}
		document.Lookup("n_filt").Fields["condition"] = "amount > 999"
		partial, err := json.Marshal(layout{SQLHash: hashOf("unpublished"), Document: document})
		if err != nil {
			t.Fatal(err)
		}
		if err := replaceFile(root, files.layoutPath, partial, files.canvas); err != nil {
			t.Fatal(err)
		}
		// The kernel must release the lock even without Close.
		defer lock.Close()
		os.Exit(23)
	}

	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	initial, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	child := func(action string, want int) {
		t.Helper()
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEditorProcessLock$")
		command.Env = append(os.Environ(), "STREAM_TEST_EDITOR_DIR="+project.Root, "STREAM_TEST_EDITOR_ACTION="+action)
		output, err := command.CombinedOutput()
		if command.ProcessState == nil || command.ProcessState.ExitCode() != want {
			t.Fatalf("%s: %v %s", action, err, output)
		}
	}
	_, err = project.Deploy(document, initial.Revision, func(_ *Document, persist func() (Saved, error)) error {
		if _, err := persist(); err != nil {
			return err
		}
		child("probe", 0)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	child("interrupt", 23)
	loaded, base, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	if base == initial.Revision || loaded.Lookup("n_filt").Field("condition") != "amount > 500" {
		t.Fatal("interrupted layout hid the committed SQL or the revision change")
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 777"
	if _, err := project.Save(document, initial.Revision); !errors.Is(err, ErrChanged) {
		t.Fatal(err)
	}
	if _, err := project.Save(loaded, base); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(initial.Path)
	if err != nil || string(body) != initial.SQL {
		t.Fatalf("recovery changed SQL: %s %v", body, err)
	}
}

func TestEditorExternalWriteDuringPublication(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	initial, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(project.Root)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	document.Lookup("n_filt").Fields["condition"] = "amount > 123"
	external := []byte("-- edited outside stream\n" + initial.SQL)
	_, err = project.Deploy(document, initial.Revision, func(_ *Document, persist func() (Saved, error)) error {
		if _, err := persist(); err != nil {
			return err
		}
		if err := os.WriteFile(initial.Path, external, 0644); err != nil {
			t.Fatal(err)
		}
		return errors.New("installation refused")
	})
	if !errors.Is(err, ErrChanged) {
		t.Fatal(err)
	}
	for _, previous := range [][]byte{nil, []byte(initial.SQL)} {
		if err := replaceFile(root, filepath.Join("shop", "shop.sql"), []byte("draft"), previous); !errors.Is(err, ErrChanged) {
			t.Fatalf("publication after external write: %v", err)
		}
	}
	body, err := os.ReadFile(initial.Path)
	if err != nil || !bytes.Equal(body, external) {
		t.Fatalf("external edit lost: %s %v", body, err)
	}
}
