package orm

func StrOrEmpty(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}
