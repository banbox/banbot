package colls

import "reflect"

// DeepCopy returns a deep copy of v: pointers, interfaces, maps (values only; keys are shared), slices, arrays
// and exported struct fields are copied recursively, everything else is copied by value. Nil maps, slices and
// pointers stay nil and nil interface values stay nil, so NULL semantics survive.
func DeepCopy(v any) any {
	cp := DeepCopyValue(reflect.ValueOf(v))
	if !cp.IsValid() {
		return nil
	}
	return cp.Interface()
}

// DeepCopyValue is the reflect form of DeepCopy. Values that cannot be interfaced (unexported fields) are
// returned unchanged.
func DeepCopyValue(val reflect.Value) reflect.Value {
	if !val.IsValid() || !val.CanInterface() {
		return val
	}
	switch val.Kind() {
	case reflect.Interface:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.New(val.Type()).Elem()
		res.Set(DeepCopyValue(val.Elem()))
		return res
	case reflect.Map:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.MakeMapWithSize(val.Type(), val.Len())
		iter := val.MapRange()
		for iter.Next() {
			res.SetMapIndex(iter.Key(), DeepCopyValue(iter.Value()))
		}
		return res
	case reflect.Slice:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.MakeSlice(val.Type(), val.Len(), val.Len())
		for i := 0; i < val.Len(); i++ {
			res.Index(i).Set(DeepCopyValue(val.Index(i)))
		}
		return res
	case reflect.Array:
		res := reflect.New(val.Type()).Elem()
		for i := 0; i < val.Len(); i++ {
			res.Index(i).Set(DeepCopyValue(val.Index(i)))
		}
		return res
	case reflect.Ptr:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.New(val.Type().Elem())
		res.Elem().Set(DeepCopyValue(val.Elem()))
		return res
	case reflect.Struct:
		res := reflect.New(val.Type()).Elem()
		res.Set(val)
		for i := 0; i < val.NumField(); i++ {
			src, dst := val.Field(i), res.Field(i)
			if !src.CanInterface() || !dst.CanSet() {
				continue
			}
			dst.Set(DeepCopyValue(src))
		}
		return res
	default:
		return val
	}
}
