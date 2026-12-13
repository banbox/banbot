package op

import (
	"encoding/json"
	"sort"
	"strings"
)

// Header is a request header every operation of a mount takes.
type Header struct {
	Name, Description string
	Required          bool
}

// Mount is a set of operations served under one route prefix.
type Mount struct {
	Prefix string
	Ops    []Op
	// Headers are documented as header parameters of every operation (for example the account header).
	Headers []Header
}

// DocInfo describes the document: its title, version and security schemes.
// Document versions are independent of BanBot releases.
type DocInfo struct {
	Title, Version string
	// Schemes are OpenAPI securityScheme objects keyed by name; every scheme is required.
	Schemes map[string]map[string]string
}

// BasicAuth and BearerJWT are the security schemes of the dev and live servers.
func BasicAuth() map[string]string { return map[string]string{"type": "http", "scheme": "basic"} }

func BearerJWT() map[string]string {
	return map[string]string{"type": "apiKey", "in": "header", "name": "X-Authorization",
		"description": "Send Bearer followed by a space and the JWT."}
}

var levelNames = [...]string{"read", "operate", "trade"}

func levelName(l Level) string { return levelNames[min(max(int(l), 0), len(levelNames)-1)] }

func exposureNames(e Exposure) []string {
	var names []string
	for _, item := range []struct {
		bit  Exposure
		name string
	}{{ExposeLocal, "local"}, {ExposeRemote, "remote"}, {ExposeGateway, "gateway"}} {
		if e&item.bit != 0 {
			names = append(names, item.name)
		}
	}
	return names
}

// OpenAPI builds the OpenAPI 3.1 document of the mounts. Schemas are the same
// JSON Schema 2020-12 trees that MCP advertises. Operations without a REST path
// are omitted: the document describes HTTP.
func OpenAPI(info DocInfo, mounts ...Mount) map[string]any {
	paths := map[string]any{}
	schemas := map[string]any{"Error": errorSchema()}
	for _, m := range mounts {
		for _, o := range m.Ops {
			meta := o.Meta()
			if meta.Path == "" {
				continue
			}
			full := strings.TrimRight(m.Prefix, "/") + meta.Path
			item, _ := paths[full].(map[string]any)
			if item == nil {
				item = map[string]any{}
				paths[full] = item
			}
			item[strings.ToLower(meta.Method)] = operationDoc(o, m.Headers, schemas)
		}
	}
	doc := map[string]any{
		"openapi": "3.1.0",
		"info":    map[string]any{"title": info.Title, "version": info.Version},
		"paths":   paths,
	}
	components := map[string]any{"schemas": schemas}
	if len(info.Schemes) != 0 {
		security := make(map[string][]string, len(info.Schemes))
		for name := range info.Schemes {
			security[name] = []string{}
		}
		components["securitySchemes"] = info.Schemes
		doc["security"] = []any{security}
	}
	doc["components"] = components
	return doc
}

func errorSchema() map[string]any {
	str := map[string]any{"type": "string"}
	return map[string]any{
		"type": "object", "required": []string{"error"},
		"properties": map[string]any{"error": map[string]any{
			"type": "object", "required": []string{"code", "message"},
			"properties": map[string]any{"code": str, "field": str, "message": str, "details": map[string]any{}},
		}},
	}
}

func operationDoc(o Op, headers []Header, schemas map[string]any) map[string]any {
	meta := o.Meta()
	doc := map[string]any{"operationId": meta.Name, "summary": meta.Summary,
		"x-level": levelName(meta.Level), "x-idempotent": meta.Idempotent, "x-exposure": exposureNames(meta.Exposure)}
	errRef := map[string]any{"description": "Error", "content": map[string]any{
		"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/Error"}}}}
	responses := map[string]any{
		"200": map[string]any{"description": "Successful response", "content": map[string]any{
			"application/json": map[string]any{"schema": hoist(schemaMap(o.OutSchema()), meta.Name+".Out", schemas)}}},
	}
	for _, status := range []string{"400", "401", "403", "500"} {
		responses[status] = errRef
	}
	doc["responses"] = responses
	var params []any
	for _, h := range headers {
		param := map[string]any{"in": "header", "name": h.Name, "required": h.Required, "schema": map[string]any{"type": "string"}}
		if h.Description != "" {
			param["description"] = h.Description
		}
		params = append(params, param)
	}
	if meta.Method == "GET" || meta.Method == "DELETE" {
		for _, p := range o.Params() {
			param := map[string]any{"in": "query", "name": p.Name, "required": p.Required,
				"schema": hoist(schemaMap(p.Schema), meta.Name+".Query."+p.Name, schemas)}
			if p.Schema.Description != "" {
				param["description"] = p.Schema.Description
			}
			params = append(params, param)
		}
	} else {
		doc["requestBody"] = map[string]any{"required": len(o.InSchema().Required) > 0, "content": map[string]any{
			"application/json": map[string]any{"schema": hoist(schemaMap(o.InSchema()), meta.Name+".In", schemas)}}}
	}
	if len(params) != 0 {
		doc["parameters"] = params
	}
	return doc
}

// hoist moves the $defs of a schema into components.schemas under a name
// prefixed by the owner, and points $ref at them: a reference to #/$defs is
// relative to the document root once the schema is embedded.
func hoist(schema map[string]any, owner string, schemas map[string]any) map[string]any {
	defs, _ := schema["$defs"].(map[string]any)
	delete(schema, "$defs")
	names := make([]string, 0, len(defs))
	for name := range defs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		schemas[owner+"."+name] = defs[name]
	}
	rewrite := func(node any) {}
	rewrite = func(node any) {
		switch v := node.(type) {
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				if name, ok := strings.CutPrefix(ref, "#/$defs/"); ok {
					v["$ref"] = "#/components/schemas/" + owner + "." + name
				}
			}
			for _, child := range v {
				rewrite(child)
			}
		case []any:
			for _, child := range v {
				rewrite(child)
			}
		}
	}
	rewrite(schema)
	for _, name := range names {
		rewrite(schemas[owner+"."+name])
	}
	return schema
}

// Marshal renders the document as indented JSON.
func Marshal(doc map[string]any) []byte {
	raw, _ := json.MarshalIndent(doc, "", "  ")
	return raw
}
