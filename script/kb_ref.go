package script

import (
	"fmt"
	"strings"

	"github.com/banbox/banbot/kb"
)

// kbScriptRefMarker in the script topic of the knowledge base is replaced by the API reference generated from
// Specs, so the slot contracts the topic documents cannot drift from the engine.
const kbScriptRefMarker = "<!-- script-api-ref -->"

func init() {
	kb.RegisterReference(kbScriptRefMarker, scriptAPIRef)
}

func scriptAPIRef(lang string) string {
	specs := Specs()
	var b strings.Builder
	head := "| Slot | Entry | Capability ceiling | Default timeout | Pure |\n|---|---|---|---|---|\n"
	if lang == kb.LangCN {
		head = "| 槽位 | 入口函数 | 能力上限 | 默认超时 | 纯函数 |\n|---|---|---|---|---|\n"
	}
	b.WriteString(head)
	for _, s := range specs {
		caps := make([]string, len(s.Allowed))
		for i, c := range s.Allowed {
			caps[i] = string(c)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %s | %s | %v |\n", s.Slot, s.Entry, strings.Join(caps, ", "), s.Timeout, s.Pure)
	}
	// The ctx description is shared by every slot; print it once.
	common := specs[0].InputDoc
	for _, s := range specs[1:] {
		n := 0
		for n < len(common) && n < len(s.InputDoc) && common[n] == s.InputDoc[n] {
			n++
		}
		common = common[:n]
	}
	if i := strings.LastIndex(common, "\n"); i >= 0 {
		common = common[:i+1]
	} else {
		common = ""
	}
	b.WriteString("\n```text\n" + strings.TrimSpace(common) + "\n```\n")
	for _, s := range specs {
		fmt.Fprintf(&b, "\n#### `%s`\n\n```text\n%s\n\n%s\n```\n", s.Slot, strings.TrimSpace(strings.TrimPrefix(s.InputDoc, common)), strings.TrimSpace(s.OutputDoc))
	}
	return b.String()
}
