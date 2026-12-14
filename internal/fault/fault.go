package fault

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const startedServicePrefix = "/daemon.StartedService/"

// Rule defines an artificial latency and/or gRPC error injection rule.
type Rule struct {
	Method  string `json:"method"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
	DelayMs int    `json:"delayMs,omitempty"`
	Count   int    `json:"count,omitempty"`
}

type storedRule struct {
	rule     Rule
	grpcCode codes.Code
	hasError bool
}

// Store holds active per-RPC fault rules and enforces them via gRPC interceptors.
type Store struct {
	mu    sync.Mutex
	rules map[string]*storedRule
}

// NewStore creates an empty fault Store.
func NewStore() *Store {
	return &Store{
		rules: make(map[string]*storedRule),
	}
}

// List returns all currently active fault rules sorted by method name.
func (s *Store) List() []Rule {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Rule, 0, len(s.rules))
	for _, entry := range s.rules {
		out = append(out, entry.rule)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Method < out[j].Method
	})
	return out
}

// Set validates and adds or replaces a fault rule.
func (s *Store) Set(rule Rule) (Rule, error) {
	method := normalizeMethodKey(rule.Method)
	if method == "" {
		return Rule{}, fmt.Errorf("method is required")
	}
	if rule.DelayMs < 0 {
		return Rule{}, fmt.Errorf("delayMs must be >= 0")
	}
	if rule.Count < 0 {
		return Rule{}, fmt.Errorf("count must be >= 0")
	}

	var grpcCode codes.Code
	var hasError bool
	trimmedCode := strings.TrimSpace(rule.Code)
	if trimmedCode != "" {
		parsed, ok := parseGRPCCode(trimmedCode)
		if !ok {
			return Rule{}, fmt.Errorf("unknown gRPC code: %q", rule.Code)
		}
		grpcCode = parsed
		hasError = parsed != codes.OK
		rule.Code = canonicalCodeName(parsed)
	} else if rule.DelayMs == 0 {
		return Rule{}, fmt.Errorf("either code or delayMs > 0 is required")
	}

	rule.Method = method
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules[method] = &storedRule{
		rule:     rule,
		grpcCode: grpcCode,
		hasError: hasError,
	}
	return rule, nil
}

// Delete removes either a single rule matching method or all rules if method is empty.
func (s *Store) Delete(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if strings.TrimSpace(method) == "" {
		n := len(s.rules)
		clear(s.rules)
		return n
	}
	key := normalizeMethodKey(method)
	if _, ok := s.rules[key]; ok {
		delete(s.rules, key)
		return 1
	}
	return 0
}

// UnaryInterceptor returns a gRPC UnaryServerInterceptor that applies matching fault rules.
func (s *Store) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := s.apply(ctx, info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamInterceptor returns a gRPC StreamServerInterceptor that applies matching fault rules.
func (s *Store) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := s.apply(ss.Context(), info.FullMethod); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func (s *Store) apply(ctx context.Context, fullMethod string) error {
	match, ok := s.consumeMatch(fullMethod)
	if !ok {
		return nil
	}
	if match.rule.DelayMs > 0 {
		timer := time.NewTimer(time.Duration(match.rule.DelayMs) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}
	if match.hasError {
		msg := match.rule.Message
		if msg == "" {
			msg = fmt.Sprintf("injected fault (%s) on %s", match.rule.Code, fullMethod)
		}
		return status.Error(match.grpcCode, msg)
	}
	return nil
}

func (s *Store) consumeMatch(fullMethod string) (storedRule, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.rules) == 0 {
		return storedRule{}, false
	}

	var matchedKey string
	if _, ok := s.rules[fullMethod]; ok {
		matchedKey = fullMethod
	} else if short, ok := strings.CutPrefix(fullMethod, startedServicePrefix); ok {
		if _, ok := s.rules[short]; ok {
			matchedKey = short
		} else if _, ok := s.rules["*"]; ok {
			matchedKey = "*"
		}
	}
	if matchedKey == "" {
		return storedRule{}, false
	}

	entry := s.rules[matchedKey]
	out := *entry
	if entry.rule.Count > 0 {
		entry.rule.Count--
		if entry.rule.Count == 0 {
			delete(s.rules, matchedKey)
		}
	}
	return out, true
}

func normalizeMethodKey(method string) string {
	trimmed := strings.TrimSpace(method)
	if trimmed == "" {
		return ""
	}
	if trimmed == "*" {
		return "*"
	}
	if short, ok := strings.CutPrefix(trimmed, startedServicePrefix); ok {
		return short
	}
	return trimmed
}

var codeByName = map[string]codes.Code{
	"OK":                  codes.OK,
	"CANCELLED":           codes.Canceled,
	"CANCELED":            codes.Canceled,
	"UNKNOWN":             codes.Unknown,
	"INVALID_ARGUMENT":    codes.InvalidArgument,
	"INVALIDARGUMENT":     codes.InvalidArgument,
	"DEADLINE_EXCEEDED":   codes.DeadlineExceeded,
	"DEADLINEEXCEEDED":    codes.DeadlineExceeded,
	"NOT_FOUND":           codes.NotFound,
	"NOTFOUND":            codes.NotFound,
	"ALREADY_EXISTS":      codes.AlreadyExists,
	"ALREADYEXISTS":       codes.AlreadyExists,
	"PERMISSION_DENIED":   codes.PermissionDenied,
	"PERMISSIONDENIED":    codes.PermissionDenied,
	"RESOURCE_EXHAUSTED":  codes.ResourceExhausted,
	"RESOURCEEXHAUSTED":   codes.ResourceExhausted,
	"FAILED_PRECONDITION": codes.FailedPrecondition,
	"FAILEDPRECONDITION":  codes.FailedPrecondition,
	"ABORTED":             codes.Aborted,
	"OUT_OF_RANGE":        codes.OutOfRange,
	"OUTOFRANGE":          codes.OutOfRange,
	"UNIMPLEMENTED":       codes.Unimplemented,
	"INTERNAL":            codes.Internal,
	"UNAVAILABLE":         codes.Unavailable,
	"DATA_LOSS":           codes.DataLoss,
	"DATALOSS":            codes.DataLoss,
	"UNAUTHENTICATED":     codes.Unauthenticated,
}

var canonicalNames = map[codes.Code]string{
	codes.OK:                 "OK",
	codes.Canceled:           "CANCELLED",
	codes.Unknown:            "UNKNOWN",
	codes.InvalidArgument:    "INVALID_ARGUMENT",
	codes.DeadlineExceeded:   "DEADLINE_EXCEEDED",
	codes.NotFound:           "NOT_FOUND",
	codes.AlreadyExists:      "ALREADY_EXISTS",
	codes.PermissionDenied:   "PERMISSION_DENIED",
	codes.ResourceExhausted:  "RESOURCE_EXHAUSTED",
	codes.FailedPrecondition: "FAILED_PRECONDITION",
	codes.Aborted:            "ABORTED",
	codes.OutOfRange:         "OUT_OF_RANGE",
	codes.Unimplemented:      "UNIMPLEMENTED",
	codes.Internal:           "INTERNAL",
	codes.Unavailable:        "UNAVAILABLE",
	codes.DataLoss:           "DATA_LOSS",
	codes.Unauthenticated:    "UNAUTHENTICATED",
}

func parseGRPCCode(name string) (codes.Code, bool) {
	upper := strings.ToUpper(strings.TrimSpace(name))
	code, ok := codeByName[upper]
	return code, ok
}

func canonicalCodeName(code codes.Code) string {
	if name, ok := canonicalNames[code]; ok {
		return name
	}
	return code.String()
}
