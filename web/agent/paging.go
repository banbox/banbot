package agent

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/schema"
)

// Model-visible tool results above maxResult are kept server-side for the
// duration of one chat and handed out in pages through agent_result_page.
const (
	resultPageTool    = "agent_result_page"
	resultPageDefault = 8 << 10
	resultPageMax     = 16 << 10
	stashMaxEach      = 4 << 20
	stashMaxRefs      = 4
)

type resultStash map[string]string

func resultPageInfo() *schema.ToolInfo {
	return &schema.ToolInfo{Name: resultPageTool,
		Desc: "Read the next page of a large tool result that was returned as {truncated:true, ref}. Read only.",
		ParamsOneOf: schema.NewParamsOneOfByParams(map[string]*schema.ParameterInfo{
			"ref":    {Type: schema.String, Required: true, Desc: "ref from the truncated result"},
			"offset": {Type: schema.Integer, Desc: "byte offset, use next_offset from the previous page"},
			"limit":  {Type: schema.Integer, Desc: "max bytes, up to 16384"},
		})}
}

func utf8Cut(text string, i int) int {
	i = min(max(i, 0), len(text))
	for i > 0 && i < len(text) && !utf8.RuneStart(text[i]) {
		i--
	}
	return i
}

func pageEnvelope(ref, text string, offset, limit int) string {
	start := utf8Cut(text, offset)
	end := utf8Cut(text, start+limit)
	if end <= start && start < len(text) {
		end = min(start+utf8.UTFMax, len(text))
	}
	out := map[string]any{"ref": ref, "bytes": len(text), "offset": start, "page": text[start:end]}
	if end < len(text) {
		out["next_offset"] = end
	} else {
		out["done"] = true
	}
	raw, _ := json.Marshal(out)
	return string(raw)
}

// fit returns text unchanged when small, otherwise a first page plus a ref.
func (st resultStash) fit(text string) string {
	if len(text) <= maxResult {
		return text
	}
	if len(text) > stashMaxEach || len(st) >= stashMaxRefs {
		raw, _ := json.Marshal(mcp.ToolError{Stage: "result", Reason: "Result is too large. Use a smaller query or page."})
		return fmt.Sprintf(`{"error":%s}`, raw)
	}
	ref := fmt.Sprintf("r%d", len(st)+1)
	st[ref] = text
	env := pageEnvelope(ref, text, 0, resultPageDefault)
	return `{"truncated":true,"hint":"call agent_result_page{ref,offset} for the rest","first":` + env + `}`
}

func (st resultStash) page(args string) (string, bool) {
	var in struct {
		Ref    string `json:"ref"`
		Offset int    `json:"offset"`
		Limit  int    `json:"limit"`
	}
	if json.Unmarshal([]byte(args), &in) != nil {
		return "", false
	}
	text, ok := st[in.Ref]
	if !ok {
		return "", false
	}
	if in.Limit <= 0 || in.Limit > resultPageMax {
		in.Limit = resultPageDefault
	}
	return pageEnvelope(in.Ref, text, in.Offset, in.Limit), true
}
