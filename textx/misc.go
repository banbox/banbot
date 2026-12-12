package textx

import (
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

var regHolds, _ = regexp.Compile("[{]([^}]+)[}]")

/*
SplitSolid
String segmentation, ignore empty strings in the return result
字符串分割，忽略返回结果中的空字符串
*/
func SplitSolid(text string, sep string, unique bool) []string {
	arr := strings.Split(text, sep)
	var result []string
	var hit = make(map[string]bool)
	for _, str := range arr {
		if str != "" {
			if unique {
				if _, ok := hit[str]; !ok {
					hit[str] = true
					result = append(result, str)
				}
			} else {
				result = append(result, str)
			}
		}
	}
	return result
}

func SplitToMap(text string, sep string) map[string]bool {
	arr := strings.Split(text, sep)
	var result = make(map[string]bool)
	for _, str := range arr {
		str = strings.TrimSpace(str)
		if str != "" {
			result[str] = true
		}
	}
	return result
}

func FormatWithMap(text string, args map[string]interface{}) string {
	var b strings.Builder
	matches := regHolds.FindAllStringSubmatchIndex(text, -1)
	var lastEnd int
	for _, mat := range matches {
		start, end := mat[2], mat[3]
		b.WriteString(text[lastEnd : start-1])
		holdText := text[start:end]
		parts := strings.Split(holdText, ":")
		valFmt := "%v"
		if len(parts) > 1 && len(parts[1]) > 0 {
			valFmt = "%" + parts[1]
		}
		if val, ok := args[parts[0]]; ok {
			b.WriteString(fmt.Sprintf(valFmt, val))
		}
		lastEnd = end + 1
	}
	b.WriteString(text[lastEnd:])
	return b.String()
}

func PrintErr(e error) string {
	if e == nil {
		return ""
	}
	var pgErr *pgconn.PgError
	if errors.As(e, &pgErr) {
		return fmt.Sprintf("(SqlState %v) %s: %s, where=%s from %s.%s", pgErr.Code, pgErr.Message,
			pgErr.Detail, pgErr.Where, pgErr.SchemaName, pgErr.TableName)
	}
	return e.Error()
}

func MD5(data []byte) string {
	hash := md5.New()
	hash.Write(data)
	hashInBytes := hash.Sum(nil)

	return hex.EncodeToString(hashInBytes)
}
