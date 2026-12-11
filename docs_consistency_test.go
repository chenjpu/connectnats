package connectnats

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestDocumentationConsistency keeps the mechanically checkable parts of the
// docs from drifting. Every rule below either holds or names the file and line;
// none of them tries to read prose.
//
// It deliberately does not compare the gate/mutation/claim counts with
// trustlab's spec: the spec lives in another repository, so that comparison
// belongs to the trustlab run and not to this module's tests. What is checked
// here is what the repository can answer on its own.
func TestDocumentationConsistency(t *testing.T) {
	t.Run("adr numbering", testADRNumbering)
	t.Run("adr references", testADRReferences)
	t.Run("relative links", testRelativeLinks)
	t.Run("changelog", testChangelog)
}

var (
	adrHeading      = regexp.MustCompile(`(?m)^## ADR-(\d{3})\s+\S`)
	adrReference    = regexp.MustCompile(`\bADR-(\d{3})\b`)
	markdownLink    = regexp.MustCompile(`\[[^\]]*\]\(([^)\s]+)\)`)
	changelogEntry  = regexp.MustCompile(`(?m)^## \[(\d+)\.(\d+)\.(\d+)\] - (\d{4}-\d{2}-\d{2})`)
	decisionsDocRel = "docs/decisions.md"
)

// lineOf returns the 1-based line that contains pos.
func lineOf(data []byte, pos int) int {
	return 1 + bytes.Count(data[:pos], []byte("\n"))
}

// testADRNumbering requires the ADR headings to be unique, contiguous, and
// ascending. A duplicated or renumbered entry breaks every cross-document
// reference at once, which is exactly the drift that is hard to see in review.
func testADRNumbering(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(decisionsDocRel)
	if err != nil {
		t.Fatalf("read %s: %v", decisionsDocRel, err)
	}
	matches := adrHeading.FindAllSubmatchIndex(data, -1)
	if len(matches) == 0 {
		t.Fatalf("%s has no ADR headings", decisionsDocRel)
	}
	for i, m := range matches {
		got, err := strconv.Atoi(string(data[m[2]:m[3]]))
		if err != nil {
			t.Fatalf("%s:%d: ADR number is not a number: %v", decisionsDocRel, lineOf(data, m[0]), err)
		}
		if want := i + 1; got != want {
			t.Fatalf("%s:%d: heading is ADR-%03d, want ADR-%03d (numbers must be unique, contiguous, and ascending)",
				decisionsDocRel, lineOf(data, m[0]), got, want)
		}
	}
}

// testADRReferences requires every ADR-NNN mention in the repository to resolve
// to a heading in docs/decisions.md. A reference to an ADR that was renumbered
// or never written reads as a promise the project did not make.
func testADRReferences(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(decisionsDocRel)
	if err != nil {
		t.Fatalf("read %s: %v", decisionsDocRel, err)
	}
	defined := make(map[string]bool, 64)
	for _, m := range adrHeading.FindAllSubmatch(data, -1) {
		defined[string(m[1])] = true
	}

	err = filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != "." && strings.HasPrefix(entry.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		switch filepath.Ext(path) {
		case ".go", ".md":
		default:
			return nil
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, m := range adrReference.FindAllSubmatchIndex(body, -1) {
			number := string(body[m[2]:m[3]])
			if !defined[number] {
				t.Errorf("%s:%d: ADR-%s is referenced but has no heading in %s", path, lineOf(body, m[0]), number, decisionsDocRel)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repository: %v", err)
	}
}

// testRelativeLinks requires every relative Markdown link in the README and in
// docs/ to point at a path that exists. External URLs and in-page anchors are
// out of scope: they cannot be checked without the network, and a network check
// is a flake.
func testRelativeLinks(t *testing.T) {
	t.Helper()
	files := []string{"README.md", filepath.Join("docs", "README.md")}
	entries, err := os.ReadDir("docs")
	if err != nil {
		t.Fatalf("read docs: %v", err)
	}
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".md" {
			files = append(files, filepath.Join("docs", entry.Name()))
		}
	}

	for _, file := range files {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		inFence := false
		for i, line := range strings.Split(string(body), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "```") {
				inFence = !inFence
				continue
			}
			if inFence {
				continue
			}
			for _, m := range markdownLink.FindAllStringSubmatch(line, -1) {
				target := m[1]
				if target == "" || strings.HasPrefix(target, "#") || strings.HasPrefix(target, "/") {
					continue
				}
				if strings.Contains(target, "://") || strings.HasPrefix(target, "mailto:") {
					continue
				}
				if cut := strings.IndexByte(target, '#'); cut >= 0 {
					target = target[:cut]
				}
				if target == "" {
					continue
				}
				resolved := filepath.Join(filepath.Dir(file), target)
				if _, err := os.Stat(resolved); err != nil {
					t.Errorf("%s:%d: link target %q does not exist", file, i+1, m[1])
				}
			}
		}
	}
}

// testChangelog requires the released versions to be unique, strictly
// descending, and dated, with dates that never move forward down the file. The
// version that ships is read from the top entry by humans and by release notes,
// so a second 1.0.2 or an out-of-order block is a real defect.
func testChangelog(t *testing.T) {
	t.Helper()
	body, err := os.ReadFile("CHANGELOG.md")
	if err != nil {
		t.Fatalf("read CHANGELOG.md: %v", err)
	}
	matches := changelogEntry.FindAllSubmatchIndex(body, -1)
	if len(matches) == 0 {
		t.Fatal("CHANGELOG.md has no \"## [x.y.z] - YYYY-MM-DD\" entries")
	}
	seen := make(map[string]bool, len(matches))
	var previous [3]int
	var previousDate time.Time
	for i, m := range matches {
		version := string(body[m[2]:m[7]])
		if seen[version] {
			t.Fatalf("CHANGELOG.md:%d: version %s appears twice", lineOf(body, m[0]), version)
		}
		seen[version] = true
		var current [3]int
		for part := range current {
			current[part], err = strconv.Atoi(string(body[m[2+2*part]:m[3+2*part]]))
			if err != nil {
				t.Fatalf("CHANGELOG.md:%d: version %s is not numeric: %v", lineOf(body, m[0]), version, err)
			}
		}
		date, err := time.Parse("2006-01-02", string(body[m[8]:m[9]]))
		if err != nil {
			t.Fatalf("CHANGELOG.md:%d: version %s has an invalid date: %v", lineOf(body, m[0]), version, err)
		}
		if i > 0 {
			if compareVersions(current, previous) >= 0 {
				t.Fatalf("CHANGELOG.md:%d: version %s must be lower than the entry above it", lineOf(body, m[0]), version)
			}
			if date.After(previousDate) {
				t.Fatalf("CHANGELOG.md:%d: version %s is dated after the entry above it", lineOf(body, m[0]), version)
			}
		}
		previous, previousDate = current, date
	}
}

// compareVersions orders two numeric major.minor.patch triples.
func compareVersions(a, b [3]int) int {
	for i := range a {
		switch {
		case a[i] < b[i]:
			return -1
		case a[i] > b[i]:
			return 1
		}
	}
	return 0
}
