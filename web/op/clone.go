package op

import (
	"net/http"
	"reflect"
	"strings"
)

// Fiber and fasthttp hand out strings that point into buffers the next request overwrites. Whatever a handler
// keeps after it returns (a principal, a stored record, a map key) must be a copy made with these helpers or
// strings.Clone.

// CloneStrings replaces every string reachable through the exported fields of the value ptr points to by a copy.
func CloneStrings(ptr any) { cloneStrings(reflect.ValueOf(ptr)) }

func cloneStrings(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			cloneStrings(v.Elem())
		}
	case reflect.Struct:
		for i := range v.NumField() {
			cloneStrings(v.Field(i))
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			cloneStrings(v.Index(i))
		}
	case reflect.Map:
		if v.IsNil() || !v.CanSet() {
			return
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			key, val := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
			key.Set(it.Key())
			val.Set(it.Value())
			cloneStrings(key)
			cloneStrings(val)
			out.SetMapIndex(key, val)
		}
		v.Set(out)
	case reflect.Interface:
		if v.IsNil() || !v.CanSet() {
			return
		}
		val := reflect.New(v.Elem().Type()).Elem()
		val.Set(v.Elem())
		cloneStrings(val)
		v.Set(val)
	case reflect.String:
		if v.CanSet() {
			v.SetString(strings.Clone(v.String()))
		}
	}
}

// CloneRequest copies the strings of a request converted from fasthttp before a handler sees it.
func CloneRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out := r.Clone(r.Context())
		header := make(http.Header, len(r.Header))
		for name, values := range r.Header {
			for _, value := range values {
				header[strings.Clone(name)] = append(header[name], strings.Clone(value))
			}
		}
		out.Header = header
		out.Method, out.Proto, out.Host = strings.Clone(r.Method), strings.Clone(r.Proto), strings.Clone(r.Host)
		out.RequestURI = strings.Clone(r.RequestURI)
		CloneStrings(out.URL)
		next.ServeHTTP(w, out)
	})
}
