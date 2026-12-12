// Command docs validates module README frontmatter and generates the library catalog.
//
// Run it from the repository root:
//
//	go run ./tools/docs check    # validate every module README; fail if the catalog is stale
//	go run ./tools/docs catalog  # regenerate docs/libraries.md
//	go run ./tools/docs json     # print the catalog as JSON on stdout
//
// The frontmatter schema is described in the root README.md, section "Module metadata".
package main

import (
	"encoding/json"
	"fmt"
	"os"
)

const catalogPath = "docs/libraries.md"

func main() {
	if len(os.Args) != 2 {
		usage()
	}
	if err := run(os.Args[1], "."); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: go run ./tools/docs check|catalog|json")
	os.Exit(2)
}

func run(cmd, root string) error {
	repo, err := loadRepo(root)
	if err != nil {
		return err
	}
	switch cmd {
	case "check":
		problems := repo.validate()
		problems = append(problems, repo.checkCatalog()...)
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, p)
		}
		if len(problems) > 0 {
			return fmt.Errorf("docs check: %d problem(s)", len(problems))
		}
		fmt.Printf("docs check: %d modules OK\n", len(repo.modules))
		return nil
	case "catalog":
		if problems := repo.validate(); len(problems) > 0 {
			for _, p := range problems {
				fmt.Fprintln(os.Stderr, p)
			}
			return fmt.Errorf("docs catalog: fix %d problem(s) first", len(problems))
		}
		return os.WriteFile(repo.path(catalogPath), []byte(renderCatalog(repo.modules)), 0o644)
	case "json":
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(repo.modules)
	default:
		usage()
		return nil
	}
}
