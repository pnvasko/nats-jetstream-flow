package main

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Module is one module's README frontmatter, plus where it was found.
type Module struct {
	Name         string   `yaml:"name" json:"name"`
	Import       string   `yaml:"import" json:"import"`
	Type         string   `yaml:"type" json:"type"`
	Language     string   `yaml:"language" json:"language"`
	Stability    string   `yaml:"stability" json:"stability"`
	Description  string   `yaml:"description" json:"description"`
	Capabilities []string `yaml:"capabilities" json:"capabilities"`
	Exports      []string `yaml:"exports" json:"exports"`
	Uses         []string `yaml:"uses" json:"uses"`
	Dependencies []string `yaml:"dependencies" json:"dependencies"`
	Keywords     []string `yaml:"keywords,omitempty" json:"keywords,omitempty"`
	Agents       string   `yaml:"agents,omitempty" json:"agents,omitempty"`

	// Dir is the README's directory relative to the repository root, "." for the root.
	Dir string `yaml:"-" json:"dir"`
	// keys are the frontmatter keys present, to tell a missing field from an empty one.
	keys []string
}

var requiredKeys = []string{
	"name", "import", "type", "language", "stability", "description",
	"capabilities", "exports", "uses", "dependencies",
}

// skipDirs are never searched for modules, besides hidden directories.
var skipDirs = map[string]bool{"doc": true, "potential_new_block": true, "testdata": true, "vendor": true}

type repo struct {
	root       string
	modulePath string
	modules    []*Module // sorted by Dir
	errs       []string  // problems found while loading
}

func (r *repo) path(rel string) string { return filepath.Join(r.root, filepath.FromSlash(rel)) }

// loadRepo reads go.mod and every module README under root. A README without frontmatter
// is not a module and is skipped.
func loadRepo(root string) (*repo, error) {
	gomod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return nil, fmt.Errorf("run from the repository root: %w", err)
	}
	r := &repo{root: root, modulePath: modulePath(gomod)}
	if r.modulePath == "" {
		return nil, errors.New("go.mod has no module line")
	}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel != "." && (strings.HasPrefix(d.Name(), ".") || skipDirs[d.Name()]) {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() != "README.md" {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		m, err := parseFrontmatter(data)
		if err != nil {
			r.errs = append(r.errs, fmt.Sprintf("%s: %v", rel, err))
			return nil
		}
		if m != nil {
			m.Dir = path.Dir(rel)
			r.modules = append(r.modules, m)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(r.modules, func(a, b *Module) int { return strings.Compare(a.Dir, b.Dir) })
	return r, nil
}

func modulePath(gomod []byte) string {
	for _, line := range strings.Split(string(gomod), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "module" {
			return strings.Trim(f[1], `"`)
		}
	}
	return ""
}

// parseFrontmatter returns nil, nil when data has no frontmatter. Unknown keys are errors.
func parseFrontmatter(data []byte) (*Module, error) {
	data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	rest, ok := bytes.CutPrefix(data, []byte("---\n"))
	if !ok {
		return nil, nil
	}
	block, _, ok := bytes.Cut(rest, []byte("\n---\n"))
	if !ok {
		return nil, errors.New("frontmatter is not closed by a --- line")
	}
	var keys map[string]any
	if err := yaml.Unmarshal(block, &keys); err != nil {
		return nil, fmt.Errorf("frontmatter: %w", err)
	}
	m := &Module{}
	dec := yaml.NewDecoder(bytes.NewReader(block))
	dec.KnownFields(true)
	if err := dec.Decode(m); err != nil {
		return nil, fmt.Errorf("frontmatter: %w", err)
	}
	for k := range keys {
		m.keys = append(m.keys, k)
	}
	return m, nil
}

var (
	kebab       = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	types       = []string{"library", "package", "schema"}
	stabilities = []string{"stable", "beta", "experimental"}
)

// validate returns every problem found, each prefixed with the README it concerns.
func (r *repo) validate() []string {
	problems := slices.Clone(r.errs)
	names := map[string]string{} // import path → module name
	seen := map[string]string{}  // module name → dir
	for _, m := range r.modules {
		names[m.Import] = m.Name
	}
	agentsMD, _ := os.ReadFile(r.path("AGENTS.md"))

	for _, m := range r.modules {
		readme := path.Join(m.Dir, "README.md")
		bad := func(format string, args ...any) {
			problems = append(problems, readme+": "+fmt.Sprintf(format, args...))
		}
		for _, k := range requiredKeys {
			if !slices.Contains(m.keys, k) {
				bad("missing required field %q", k)
			}
		}

		wantName := path.Base(m.Dir)
		if m.Dir == "." {
			wantName = path.Base(r.modulePath)
		}
		if m.Name != wantName {
			bad("name %q must be %q", m.Name, wantName)
		}
		if !kebab.MatchString(m.Name) {
			bad("name %q must be kebab-case", m.Name)
		}
		if other, dup := seen[m.Name]; dup {
			bad("name %q is also used by %s", m.Name, other)
		}
		seen[m.Name] = m.Dir

		if !slices.Contains(types, m.Type) {
			bad("type %q must be one of %v", m.Type, types)
		}
		if m.Language != "go" {
			bad("language %q must be go", m.Language)
		}
		if !slices.Contains(stabilities, m.Stability) {
			bad("stability %q must be one of %v", m.Stability, stabilities)
		}
		if d := m.Description; d == "" || len(d) > 120 || strings.Contains(d, "\n") {
			bad("description must be one line of 1–120 characters (has %d)", len(d))
		}
		if len(m.Capabilities) == 0 {
			bad("capabilities must not be empty")
		}
		for _, list := range []struct {
			field  string
			values []string
		}{{"capabilities", m.Capabilities}, {"dependencies", m.Dependencies}} {
			for _, v := range list.values {
				if !kebab.MatchString(v) {
					bad("%s entry %q must be kebab-case", list.field, v)
				}
			}
		}
		if m.Agents != "" {
			if _, err := os.Stat(r.path(path.Join(m.Dir, m.Agents))); err != nil {
				bad("agents file %s does not exist", m.Agents)
			}
		}
		listed := "`.`"
		if m.Dir != "." {
			listed = "`" + m.Dir + "/`"
		}
		if !bytes.Contains(agentsMD, []byte(listed)) {
			bad("module %s is not listed in the root AGENTS.md", listed)
		}

		pkgDir, ok := r.packageDir(m.Import)
		if !ok || (m.Dir != "." && pkgDir != m.Dir && !strings.HasPrefix(pkgDir, m.Dir+"/")) {
			bad("import %q must be %s/%s or a package below it", m.Import, r.modulePath, m.Dir)
			continue
		}
		pkg, err := r.scanPackage(pkgDir)
		if err != nil {
			bad("import %q: %v", m.Import, err)
			continue
		}
		for _, e := range m.Exports {
			if !pkg.exported[e] {
				bad("exports entry %q is not an exported identifier of %s", e, m.Import)
			}
		}
		var uses []string
		for _, imp := range pkg.imports {
			if imp == m.Import || (imp != r.modulePath && !strings.HasPrefix(imp, r.modulePath+"/")) {
				continue
			}
			name, ok := names[imp]
			if !ok {
				bad("imports %s, which has no module README", imp)
				continue
			}
			uses = append(uses, name)
		}
		slices.Sort(uses)
		uses = slices.Compact(uses)
		declared := slices.Sorted(slices.Values(m.Uses))
		if !slices.Equal(uses, declared) {
			bad("uses %v must match the in-repo imports %v", declared, uses)
		}
	}
	return problems
}

// packageDir maps an import path of this module to its directory relative to the root.
func (r *repo) packageDir(importPath string) (string, bool) {
	if importPath == r.modulePath {
		return ".", true
	}
	rel, ok := strings.CutPrefix(importPath, r.modulePath+"/")
	return rel, ok
}

type pkgInfo struct {
	exported map[string]bool
	imports  []string
}

// scanPackage collects the exported top-level identifiers and the imports of the
// non-test Go files in dir.
func (r *repo) scanPackage(dir string) (*pkgInfo, error) {
	files, err := filepath.Glob(filepath.Join(r.path(dir), "*.go"))
	if err != nil {
		return nil, err
	}
	info := &pkgInfo{exported: map[string]bool{}}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		for _, imp := range file.Imports {
			info.imports = append(info.imports, strings.Trim(imp.Path.Value, `"`))
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.IsExported() {
					info.exported[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() {
							info.exported[s.Name.Name] = true
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() {
								info.exported[n.Name] = true
							}
						}
					}
				}
			}
		}
	}
	if len(info.exported) == 0 && len(info.imports) == 0 {
		return nil, errors.New("no Go package found")
	}
	return info, nil
}

// checkCatalog reports whether the committed catalog matches the frontmatter.
func (r *repo) checkCatalog() []string {
	got, err := os.ReadFile(r.path(catalogPath))
	if err != nil {
		return []string{fmt.Sprintf("%s: %v; run go run ./tools/docs catalog", catalogPath, err)}
	}
	if string(got) != renderCatalog(r.modules) {
		return []string{catalogPath + ": out of date; run go run ./tools/docs catalog"}
	}
	return nil
}
