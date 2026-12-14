package main

import (
	"go/ast"
	"go/token"
)

// AC identifiers from plan_docs/aws-full-surface-conformance-audit.md.
const (
	ACCreateSemantics = "AC1"
	ACFieldRoundTrip  = "AC2"
	ACIdentity        = "AC3"
	ACTags            = "AC4"
	ACState           = "AC5"
	ACPersistence     = "AC6"
	ACUpdate          = "AC7"
	ACCloudFormation  = "AC8"
	ACErrors          = "AC9"
	ACDefaults        = "AC10"
)

// severity and confidence are ordered low → high by rank().
const (
	SevCritical = "critical"
	SevHigh     = "high"
	SevMedium   = "medium"
	SevLow      = "low"

	ConfHigh   = "high"
	ConfMedium = "medium"
	ConfLow    = "low"
)

// Service is one entry from internal/aws/adapter/services.go.
type Service struct {
	SigV4Name      string
	TargetPrefix   string
	ProviderPrefix string
	QueryActions   []string
	File           string
	Line           int
	Tier           string // full | metadata | limited
	TierSource     string // ui | override | default
	TierNote       string
}

// Operation is one registered provider route ("ProviderPrefix.Action").
type Operation struct {
	Service        string // SigV4 service name, empty when the prefix is unclassified
	ProviderPrefix string
	Action         string
	Handler        string
	Receiver       string
	PkgDir         string
	File           string
	Line           int
	RouteFile      string
	RouteLine      int

	UnitTest        bool
	IntegrationTest bool
	Terraform       bool
	TerraformTypes  []string

	// Stub is true when the route points at notImplemented(...) or a similar
	// deliberate refusal. There is no behavior to audit behind it; the
	// inventory records it so the gap is explicit.
	Stub bool

	Notes []string
}

// Finding is one mechanical static-analysis result.
type Finding struct {
	AC         string
	Check      string
	Service    string
	Operation  string
	File       string
	Line       int
	Severity   string
	Confidence string
	Summary    string
	Evidence   string
	Wave       string
}

// Anomaly records inventory-shape problems that are not behavior findings
// (they would otherwise need a taxonomy ID they do not deserve).
type Anomaly struct {
	Kind    string // unclassified-route | duplicate-route | missing-route | orphan-handler
	Service string
	Detail  string
	File    string
	Line    int
}

// FuncInfo is one function or method declaration in an AWS package.
type FuncInfo struct {
	Name    string
	Recv    string
	File    *FileInfo
	Decl    *ast.FuncDecl
	Pkg     *Package
	Line    int
	Comment string
}

// TypeInfo is one named type in an AWS package.
type TypeInfo struct {
	Name   string
	File   *FileInfo
	Struct *ast.StructType
	Line   int
}

// FileInfo carries the parsed form of one Go source file.
type FileInfo struct {
	Path    string // absolute
	Rel     string // repo-relative, slash separated
	Src     []byte
	AST     *ast.File
	Imports map[string]string // local name → import path
	Pkg     *Package
}

// Package groups the files of one directory.
type Package struct {
	Dir   string
	Rel   string
	Fset  *token.FileSet
	Files []*FileInfo
	Funcs map[string][]*FuncInfo
	Types map[string]*TypeInfo

	// token bag for the whole package (identifiers + string literals)
	tokens map[string]bool
}

// ParamRead records one request parameter key read by a handler.
type ParamRead struct {
	Key  string
	File *FileInfo
	Line int
}

// Guard classifies an if-condition that wraps a write.
type Guard struct {
	Kind string // nonempty | presence | other
	Expr string
}

// Repo is the parsed AWS surface.
type Repo struct {
	Root       string
	Fset       *token.FileSet
	Services   []*Service
	Operations []*Operation
	Findings   []*Finding
	Anomalies  []*Anomaly

	byService map[string]*Service
	byPrefix  map[string][]*Service
	byKey     map[string]*Operation
	pkgs      map[string]*Package
	files     []*FileInfo
}
