package chcol

import (
	"math"
	"reflect"
)

// jsonSafeForMarshal returns a structure suitable for encoding/json when serializing
// ClickHouse JSON values. Non-finite floats are mapped to nil, matching the server's
// default JSON rendering (output_format_json_quote_denormals = 0).
func jsonSafeForMarshal(v any) any {
	if v == nil {
		return nil
	}

	switch vv := v.(type) {
	case float64:
		if math.IsNaN(vv) || math.IsInf(vv, 0) {
			return nil
		}
		return vv
	case float32:
		if math.IsNaN(float64(vv)) || math.IsInf(float64(vv), 0) {
			return nil
		}
		return vv
	case Variant:
		if vv.Nil() {
			return nil
		}
		return jsonSafeForMarshal(vv.value)
	case map[string]any:
		out := make(map[string]any, len(vv))
		for k, val := range vv {
			out[k] = jsonSafeForMarshal(val)
		}
		return out
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice:
		if rv.IsNil() {
			return nil
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = jsonSafeForMarshal(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Key().Kind() != reflect.String {
			return v
		}
		out := make(map[string]any, rv.Len())
		for _, key := range rv.MapKeys() {
			out[key.String()] = jsonSafeForMarshal(rv.MapIndex(key).Interface())
		}
		return out
	default:
		return v
	}
}
