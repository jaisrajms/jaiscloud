package main

import (
	"os"
	"path/filepath"
	"sort"
)

// cfnRow is one registered CloudFormation resource handler as seen by the
// scanner: the resource type, its constructor, the provider actions it calls and
// how many template properties reach those actions.
type cfnRow struct {
	ResourceType string
	Constructor  string
	File         string
	Line         int
	Actions      []string
	Properties   int
	SentParams   int
}

// cfnRows parses the RegisterHandler calls in cmd/jaiscloud-aws/main.go and
// summarises each handler. It is report inventory, not a check; check 8 owns
// the property-parity findings.
func (r *Repo) cfnRows() []cfnRow {
	mainPath := filepath.Join(r.Root, "cmd", "jaiscloud-aws", "main.go")
	data, err := os.ReadFile(mainPath)
	if err != nil {
		return nil
	}
	handlerPkg := r.pkgs["internal/aws/provider/stack/handlers"]
	if handlerPkg == nil {
		return nil
	}
	var rows []cfnRow
	for _, m := range cfnRegisterRe.FindAllStringSubmatch(string(data), -1) {
		resourceType, ctor := m[1], m[2]
		cfnFn := findFunc(handlerPkg, "", ctor)
		if cfnFn == nil {
			continue
		}
		fns := reachable(cfnFn, 3)
		rows = append(rows, cfnRow{
			ResourceType: resourceType,
			Constructor:  ctor,
			File:         cfnFn.File.Rel,
			Line:         cfnFn.Line,
			Actions:      collectActionCalls(fns),
			Properties:   len(collectPropKeys(fns)),
			SentParams:   len(collectSentKeys(fns)),
		})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ResourceType < rows[j].ResourceType })
	return rows
}
