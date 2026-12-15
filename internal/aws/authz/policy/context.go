package policy

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// ContextValue holds the canonical string representation of one or more
// values for a condition key. Typed values supplied by callers (booleans,
// numbers, timestamps) are normalized when the context is built.
type ContextValue struct {
	Values []string
}

// Strings returns a copy of the context values.
func (v ContextValue) Strings() []string {
	if len(v.Values) == 0 {
		return nil
	}
	out := make([]string, len(v.Values))
	copy(out, v.Values)
	return out
}

// NewContextValue normalizes a typed Go value into a ContextValue. Supported
// inputs are strings, booleans, integer/float numbers, json.Number,
// time.Time (formatted as RFC3339 UTC) and slices/arrays of those types.
func NewContextValue(value any) (ContextValue, error) {
	if value == nil {
		return ContextValue{}, nil
	}
	switch v := value.(type) {
	case ContextValue:
		return ContextValue{Values: append([]string(nil), v.Values...)}, nil
	case string:
		return ContextValue{Values: []string{v}}, nil
	case bool:
		return ContextValue{Values: []string{strconv.FormatBool(v)}}, nil
	case int:
		return ContextValue{Values: []string{strconv.Itoa(v)}}, nil
	case int8:
		return ContextValue{Values: []string{strconv.FormatInt(int64(v), 10)}}, nil
	case int16:
		return ContextValue{Values: []string{strconv.FormatInt(int64(v), 10)}}, nil
	case int32:
		return ContextValue{Values: []string{strconv.FormatInt(int64(v), 10)}}, nil
	case int64:
		return ContextValue{Values: []string{strconv.FormatInt(v, 10)}}, nil
	case uint:
		return ContextValue{Values: []string{strconv.FormatUint(uint64(v), 10)}}, nil
	case uint8:
		return ContextValue{Values: []string{strconv.FormatUint(uint64(v), 10)}}, nil
	case uint16:
		return ContextValue{Values: []string{strconv.FormatUint(uint64(v), 10)}}, nil
	case uint32:
		return ContextValue{Values: []string{strconv.FormatUint(uint64(v), 10)}}, nil
	case uint64:
		return ContextValue{Values: []string{strconv.FormatUint(v, 10)}}, nil
	case float32:
		return ContextValue{Values: []string{formatFloat(float64(v))}}, nil
	case float64:
		return ContextValue{Values: []string{formatFloat(v)}}, nil
	case json.Number:
		return ContextValue{Values: []string{v.String()}}, nil
	case time.Time:
		return ContextValue{Values: []string{v.UTC().Format(time.RFC3339)}}, nil
	case []string:
		return ContextValue{Values: append([]string(nil), v...)}, nil
	case []any:
		values := make([]string, 0, len(v))
		for _, item := range v {
			cv, err := NewContextValue(item)
			if err != nil {
				return ContextValue{}, err
			}
			values = append(values, cv.Values...)
		}
		return ContextValue{Values: values}, nil
	default:
		if _, isBytes := value.([]byte); isBytes {
			return ContextValue{}, fmt.Errorf("unsupported condition context value type %T", value)
		}
		rv := reflect.ValueOf(value)
		if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			values := make([]string, 0, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				cv, err := NewContextValue(rv.Index(i).Interface())
				if err != nil {
					return ContextValue{}, err
				}
				values = append(values, cv.Values...)
			}
			return ContextValue{Values: values}, nil
		}
		return ContextValue{}, fmt.Errorf("unsupported condition context value type %T", value)
	}
}

func formatFloat(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// ConditionContext supplies request condition keys to the evaluator. Keys are
// matched case-insensitively; implementations should return present=false when
// a key is absent from the request context.
type ConditionContext interface {
	Get(key string) (ContextValue, bool)
}

// MapContext is an in-memory ConditionContext with case-insensitive key
// lookup. It is the standard adapter used by callers and tests.
type MapContext struct {
	values map[string]ContextValue
}

// NewMapContext builds a MapContext from typed values. Unsupported value
// types return an error.
func NewMapContext(values map[string]any) (*MapContext, error) {
	ctx := &MapContext{values: make(map[string]ContextValue, len(values))}
	for key, value := range values {
		if err := ctx.Set(key, value); err != nil {
			return nil, err
		}
	}
	return ctx, nil
}

// MustMapContext is NewMapContext but panics on an unsupported value type; it
// is intended for tests and static contexts.
func MustMapContext(values map[string]any) *MapContext {
	ctx, err := NewMapContext(values)
	if err != nil {
		panic(err)
	}
	return ctx
}

// Set stores a typed value under key.
func (c *MapContext) Set(key string, value any) error {
	if c == nil {
		return fmt.Errorf("nil MapContext")
	}
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("condition key cannot be empty")
	}
	cv, err := NewContextValue(value)
	if err != nil {
		return err
	}
	if c.values == nil {
		c.values = make(map[string]ContextValue)
	}
	c.values[normalizeKey(key)] = cv
	return nil
}

// SetString sets a single string value.
func (c *MapContext) SetString(key, value string) {
	_ = c.Set(key, value)
}

// SetStrings sets a multi-valued key.
func (c *MapContext) SetStrings(key string, values ...string) {
	_ = c.Set(key, values)
}

// Get implements ConditionContext.
func (c *MapContext) Get(key string) (ContextValue, bool) {
	if c == nil {
		return ContextValue{}, false
	}
	cv, ok := c.values[normalizeKey(key)]
	if !ok {
		return ContextValue{}, false
	}
	return ContextValue{Values: append([]string(nil), cv.Values...)}, true
}

var tagConditionKeyPrefixes = []string{
	"aws:resourcetag/",
	"aws:principaltag/",
	"aws:requesttag/",
	"s3:requestobjecttag/",
	"s3:existingobjecttag/",
	"s3:buckettag/",
	"s3:accesspointtag/",
}

// normalizeKey lowercases condition key names (which are case-insensitive)
// while preserving the case-sensitive tag-key suffix of tag condition keys.
func normalizeKey(key string) string {
	key = strings.TrimSpace(key)
	lower := strings.ToLower(key)
	for _, prefix := range tagConditionKeyPrefixes {
		if strings.HasPrefix(lower, prefix) && len(key) >= len(prefix) {
			return prefix + key[len(prefix):]
		}
	}
	return lower
}

func lookupContext(ctx ConditionContext, key string) (ContextValue, bool) {
	if ctx == nil {
		return ContextValue{}, false
	}
	if cv, ok := ctx.Get(key); ok {
		return cv, true
	}
	lower := normalizeKey(key)
	if lower != key {
		if cv, ok := ctx.Get(lower); ok {
			return cv, true
		}
	}
	return ContextValue{}, false
}
