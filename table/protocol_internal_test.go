package table

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/table/rowblock"
)

// The block format raises the table's reader version only when a commit
// really stores a block file. The same rows written as JSON Lines ask for
// the version their schema needs and no more, so the requirement follows
// what is on disk rather than what this build happens to prefer.
func TestTheBlockFormatRaisesOnlyWhenItIsWritten(t *testing.T) {
	for _, item := range []struct {
		name       string
		format     int
		wantReader int
		wantWriter int
	}{
		{"json lines", jsonLinesFormat, 2, 2},
		{"blocks", rowblock.Version, 3, 3},
	} {
		t.Run(item.name, func(t *testing.T) {
			ctx := context.Background()
			location := "mem://protocoltest/" + strings.ToLower(rand.Text())
			writer, err := OpenWriter(ctx, location, WriterID{Pipeline: "p", Table: "a"})
			if err != nil {
				t.Fatal(err)
			}
			writeAt(t, writer, item.format, 1, formatBatch(0, 40))

			commits, err := Log(ctx, location)
			if err != nil {
				t.Fatal(err)
			}
			last := commits[len(commits)-1]
			if last.MinReaderVersion != item.wantReader || last.MinWriterVersion != item.wantWriter {
				t.Fatalf("a commit of format %d records protocol reader %d writer %d; want %d and %d",
					item.format, last.MinReaderVersion, last.MinWriterVersion, item.wantReader, item.wantWriter)
			}
			if versions := dataVersions(t, location); len(versions) != 1 {
				t.Fatalf("the commit wrote %d data files, want 1: %v", len(versions), versions)
			} else {
				for key, stored := range versions {
					if stored != item.format {
						t.Fatalf("data file %s is format %d, want %d", key, stored, item.format)
					}
				}
			}
		})
	}
}

// The registry and the versions this build speaks stay in step. A feature
// that asks for more than SupportedReaderVersion or SupportedWriterVersion
// would mark a table unreadable by the very build that wrote it, and a
// supported version no feature reaches is a number that means nothing.
func TestTheRegistryAndTheSupportedVersionsAgree(t *testing.T) {
	seen := map[string]bool{}
	highest := protocolV1
	for _, feature := range protocolFeatures {
		switch {
		case feature.name == "":
			t.Errorf("a registered feature has no name")
		case seen[feature.name]:
			t.Errorf("two registered features are called %q", feature.name)
		}
		seen[feature.name] = true
		if feature.needs.reader > SupportedReaderVersion {
			t.Errorf("feature %q needs reader %d, past this build's %d: raise SupportedReaderVersion",
				feature.name, feature.needs.reader, SupportedReaderVersion)
		}
		if feature.needs.writer > SupportedWriterVersion {
			t.Errorf("feature %q needs writer %d, past this build's %d: raise SupportedWriterVersion",
				feature.name, feature.needs.writer, SupportedWriterVersion)
		}
		if feature.needs == protocolV1 {
			t.Errorf("feature %q needs nothing above version 1, so it gates no table", feature.name)
		}
		highest = highest.highest(feature.needs)
	}
	if highest.reader != SupportedReaderVersion || highest.writer != SupportedWriterVersion {
		t.Errorf("the registry reaches reader %d writer %d, but this build claims %d and %d: every supported version needs a feature that asks for it",
			highest.reader, highest.writer, SupportedReaderVersion, SupportedWriterVersion)
	}
}

// An empty commit adds no data file, so it raises nothing for the format
// this build would have used.
func TestAnEmptyCommitRaisesNothingForTheFormat(t *testing.T) {
	commit := Commit{Version: 1, Adds: nil}
	if got := withProtocol(commit, protocolV1, rowblock.Version); got.MinReaderVersion != 0 || got.MinWriterVersion != 0 {
		t.Fatalf("an empty commit records protocol reader %d writer %d; want none",
			got.MinReaderVersion, got.MinWriterVersion)
	}
}
