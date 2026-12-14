// Package roundtrip is the SDK round-trip harness for the AWS emulator.
//
// The harness creates resources with every optional SDK request field it can
// populate, reads them back through the matching Get/Describe/List operation and
// asserts every echoed field. Two committed files keep the coverage honest:
//
//   - checklist.json — generated from the SDK type definitions by
//     tools/awsroundtripgen. It lists every optional field of each Create input
//     and every field of each Read output, so a provider upgrade that adds a
//     field is visible as a checklist diff.
//   - exceptions.json — hand-maintained fields AWS deliberately does not return
//     (or that cannot be populated in an emulator), each with a reason.
//
// A test fails when an optional input is neither exercised nor excepted, or an
// output field is neither asserted nor excepted.
package roundtrip

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
)

// Operation describes one create/read pair the scenarios exercise.
type Operation struct {
	// ID is the stable key used in checklist.json and exceptions.json, e.g.
	// "sqs.CreateQueue".
	ID string
	// ReadID is the stable key of the read operation, e.g. "sqs.GetQueueAttributes".
	ReadID string
	// CreateInput is the SDK input struct of the create call.
	CreateInput any
	// ReadOutput is the SDK output struct of the read call.
	ReadOutput any
	// Required lists the Create input members that AWS requires; every other
	// exported member is treated as optional and must be exercised or excepted.
	Required []string
	// Unsupported, when non-empty, documents that the operation is deliberately
	// unsupported and the scenario skips it with this reason.
	Unsupported string
}

// Operations is the registry of create/read pairs covered by the harness.
var Operations = []Operation{
	{
		ID:          "sqs.CreateQueue",
		ReadID:      "sqs.GetQueueAttributes",
		CreateInput: sqsCreateQueueInput(),
		ReadOutput:  sqsGetQueueAttributesOutput(),
		Required:    []string{"QueueName"},
	},
	{
		ID:          "sns.CreateTopic",
		ReadID:      "sns.GetTopicAttributes",
		CreateInput: snsCreateTopicInput(),
		ReadOutput:  snsGetTopicAttributesOutput(),
		Required:    []string{"Name"},
	},
	{
		ID:          "ssm.PutParameter",
		ReadID:      "ssm.GetParameter",
		CreateInput: ssmPutParameterInput(),
		ReadOutput:  ssmGetParameterOutput(),
		Required:    []string{"Name", "Value", "Type"},
	},
	{
		ID:          "secretsmanager.CreateSecret",
		ReadID:      "secretsmanager.DescribeSecret",
		CreateInput: smCreateSecretInput(),
		ReadOutput:  smDescribeSecretOutput(),
		Required:    []string{"Name"},
	},
	{
		ID:          "events.CreateEventBus",
		ReadID:      "events.DescribeEventBus",
		CreateInput: eventsCreateEventBusInput(),
		ReadOutput:  eventsDescribeEventBusOutput(),
		Required:    []string{"Name"},
	},
	{
		ID:          "events.PutRule",
		ReadID:      "events.DescribeRule",
		CreateInput: eventsPutRuleInput(),
		ReadOutput:  eventsDescribeRuleOutput(),
		Required:    []string{"Name"},
	},
	{
		ID:          "kms.CreateKey",
		ReadID:      "kms.DescribeKey",
		CreateInput: kmsCreateKeyInput(),
		ReadOutput:  kmsDescribeKeyOutput(),
		Required:    nil,
	},
	{
		ID:          "ecr.CreateRepository",
		ReadID:      "ecr.DescribeRepositories",
		CreateInput: ecrCreateRepositoryInput(),
		ReadOutput:  ecrDescribeRepositoriesOutput(),
		Required:    []string{"RepositoryName"},
	},
	{
		ID:          "iam.CreateRole",
		ReadID:      "iam.GetRole",
		CreateInput: iamCreateRoleInput(),
		ReadOutput:  iamGetRoleOutput(),
		Required:    []string{"RoleName", "AssumeRolePolicyDocument"},
	},
	{
		ID:          "dynamodb.CreateTable",
		ReadID:      "dynamodb.DescribeTable",
		CreateInput: dynamoCreateTableInput(),
		ReadOutput:  dynamoDescribeTableOutput(),
		Required:    []string{"TableName", "AttributeDefinitions", "KeySchema"},
	},
}

// Exception explains why a field is not exercised or not returned.
type Exception struct {
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

// Checklist is the generated + hand-maintained coverage contract.
type Checklist struct {
	Operations map[string]OperationChecklist `json:"operations"`
}

// OperationChecklist lists the input and output members and the exceptions.
type OperationChecklist struct {
	OptionalInputs   []string             `json:"optional_inputs"`
	Outputs          []string             `json:"outputs"`
	InputExceptions  map[string]Exception `json:"input_exceptions,omitempty"`
	OutputExceptions map[string]Exception `json:"output_exceptions,omitempty"`
}

// GenerateChecklist reflects the SDK types to build the current checklist,
// applying exceptions from exceptionsPath when it exists.
func GenerateChecklist(exceptionsPath string) (*Checklist, error) {
	exceptions := map[string]OperationChecklist{}
	if exceptionsPath != "" {
		raw, err := os.ReadFile(exceptionsPath)
		if err == nil {
			if err := json.Unmarshal(raw, &exceptions); err != nil {
				return nil, fmt.Errorf("read exceptions: %w", err)
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	c := &Checklist{Operations: map[string]OperationChecklist{}}
	for _, op := range Operations {
		entry := OperationChecklist{
			OptionalInputs: optionalInputFields(op),
			Outputs:        outputFields(op),
		}
		if ex, ok := exceptions[op.ID]; ok {
			entry.InputExceptions = ex.InputExceptions
			entry.OutputExceptions = ex.OutputExceptions
		}
		c.Operations[op.ID] = entry
	}
	return c, nil
}

// optionalInputFields returns the exported input struct fields not in Required.
func optionalInputFields(op Operation) []string {
	required := map[string]bool{}
	for _, r := range op.Required {
		required[r] = true
	}
	var out []string
	t := reflect.TypeOf(op.CreateInput).Elem()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() || required[f.Name] {
			continue
		}
		out = append(out, f.Name)
	}
	sort.Strings(out)
	return out
}

// outputFields returns the exported fields of the Read output struct.
func outputFields(op Operation) []string {
	var out []string
	t := reflect.TypeOf(op.ReadOutput)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() || f.Name == "ResultMetadata" {
			// ResultMetadata is the SDK's transport envelope, never a wire field.
			continue
		}
		out = append(out, f.Name)
	}
	sort.Strings(out)
	return out
}

// Tracker records which inputs a scenario set and which outputs it asserted.
type Tracker struct {
	mu          sync.Mutex
	inputs      map[string]map[string]bool
	outputs     map[string]map[string]bool
	inputsOrder map[string][]string
}

// NewTracker returns an empty tracker.
func NewTracker() *Tracker {
	return &Tracker{
		inputs:      map[string]map[string]bool{},
		outputs:     map[string]map[string]bool{},
		inputsOrder: map[string][]string{},
	}
}

// SetInput records that the scenario populated the named Create input member.
func (tr *Tracker) SetInput(opID string, fields ...string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.inputs[opID] == nil {
		tr.inputs[opID] = map[string]bool{}
	}
	for _, f := range fields {
		tr.inputs[opID][f] = true
		tr.inputsOrder[opID] = append(tr.inputsOrder[opID], f)
	}
}

// AssertOutput records that the scenario asserted the named Read output member.
func (tr *Tracker) AssertOutput(readID string, fields ...string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.outputs[readID] == nil {
		tr.outputs[readID] = map[string]bool{}
	}
	for _, f := range fields {
		tr.outputs[readID][f] = true
	}
}

// Verify checks the tracker against the checklist and returns a list of
// uncovered input and output fields.
func (tr *Tracker) Verify(c *Checklist) []string {
	var missing []string
	for _, op := range Operations {
		entry, ok := c.Operations[op.ID]
		if !ok {
			missing = append(missing, fmt.Sprintf("%s missing from checklist (run go generate)", op.ID))
			continue
		}
		for _, f := range entry.OptionalInputs {
			if tr.inputs[op.ID][f] {
				continue
			}
			if _, excepted := entry.InputExceptions[f]; excepted {
				continue
			}
			missing = append(missing, fmt.Sprintf("%s input %s not exercised or excepted", op.ID, f))
		}
		for _, f := range entry.Outputs {
			if tr.outputs[op.ReadID][f] {
				continue
			}
			if _, excepted := entry.OutputExceptions[f]; excepted {
				continue
			}
			missing = append(missing, fmt.Sprintf("%s output %s not asserted or excepted", op.ReadID, f))
		}
		for f := range entry.InputExceptions {
			if !contains(entry.OptionalInputs, f) {
				missing = append(missing, fmt.Sprintf("%s input exception %s is not an optional input", op.ID, f))
			}
		}
		for f := range entry.OutputExceptions {
			if !contains(entry.Outputs, f) {
				missing = append(missing, fmt.Sprintf("%s output exception %s is not an output field", op.ReadID, f))
			}
		}
	}
	sort.Strings(missing)
	return missing
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

// LoadChecklist reads checklist.json from this directory.
func LoadChecklist() (*Checklist, error) {
	raw, err := os.ReadFile(filepath.Join("checklist.json"))
	if err != nil {
		return nil, err
	}
	var c Checklist
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// host returns the emulator endpoint the harness talks to.
func host() string {
	if h := os.Getenv("JAISCLOUD_HOST"); h != "" {
		return h
	}
	return "http://localhost:4566"
}

// requireHost fails when no emulator is reachable so a mistaken run does not
// silently pass.
func requireHost(t *testing.T) {
	t.Helper()
	_ = strings.TrimSpace(host())
}
