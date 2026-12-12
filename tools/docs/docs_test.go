package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRepositoryDocsAreValid(t *testing.T) {
	r, err := loadRepo("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range append(r.validate(), r.checkCatalog()...) {
		t.Error(p)
	}
}

func TestValidateReportsEachProblem(t *testing.T) {
	root := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.com/m\n\ngo 1.22\n")
	write("AGENTS.md", "| `a/` | listed |\n")
	write("a/a.go", "package a\n\nimport _ \"example.com/m/b\"\n\nfunc Foo() {}\n")
	write("a/README.md", `---
name: wrong
import: example.com/m/a
type: package
language: go
stability: solid
description: Does a.
capabilities: [Not-Kebab]
exports: [Foo, Bar]
uses: []
agents: AGENTS.md
---
`)
	write("b/b.go", "package b\n")
	write("b/README.md", "# b has no frontmatter, so it is not a module\n")
	write("c/README.md", "---\nname: c\nunknown: x\n---\n")
	write("bad_name/README.md", "---\nname: bad_name\n---\n")

	r, err := loadRepo(root)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(r.validate(), "\n")
	for _, want := range []string{
		`a/README.md: missing required field "dependencies"`,
		`a/README.md: name "wrong" must be "a"`,
		`a/README.md: stability "solid"`,
		`a/README.md: capabilities entry "Not-Kebab" must be kebab-case`,
		`a/README.md: agents file AGENTS.md does not exist`,
		`a/README.md: exports entry "Bar" is not an exported identifier`,
		`a/README.md: imports example.com/m/b, which has no module README`,
		`c/README.md: frontmatter: yaml: unmarshal errors`,
		`bad_name/README.md: name "bad_name" must be kebab-case`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing problem %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "exports entry \"Foo\"") {
		t.Errorf("Foo is exported but was reported:\n%s", got)
	}
}

func TestParseFrontmatter(t *testing.T) {
	if m, err := parseFrontmatter([]byte("# no frontmatter\n")); m != nil || err != nil {
		t.Errorf("no frontmatter: got %v, %v; want nil, nil", m, err)
	}
	if _, err := parseFrontmatter([]byte("---\nname: x\n")); err == nil {
		t.Error("unclosed frontmatter: want an error")
	}
	m, err := parseFrontmatter([]byte("---\r\nname: x\r\nuses: []\r\n---\r\nbody\r\n"))
	if err != nil || m.Name != "x" || !strings.Contains(strings.Join(m.keys, ","), "uses") {
		t.Errorf("CRLF frontmatter: got %+v, %v", m, err)
	}
}
