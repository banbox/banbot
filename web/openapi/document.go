package openapi

// Document versions are independent of BanBot releases. Bump the major for a
// breaking change, the minor for compatible additions, and the patch for fixes.
func Document(title, version string, paths map[string]any, schemes Schemes) map[string]any {
	doc := map[string]any{
		"openapi": "3.0.3",
		"info":    map[string]any{"title": title, "version": version},
		"paths":   paths,
	}
	if len(schemes) != 0 {
		security := make(map[string][]string, len(schemes))
		for name := range schemes {
			security[name] = []string{}
		}
		doc["components"] = map[string]any{"securitySchemes": schemes}
		doc["security"] = []any{security}
	}
	return doc
}

type Schemes map[string]map[string]string

type Schema map[string]any

func Object(properties map[string]Schema, required ...string) Schema {
	return Schema{"type": "object", "properties": properties, "required": required}
}

func Array(items Schema) Schema {
	return Schema{"type": "array", "items": items}
}

func GET(operationID, summary string, schema Schema, parameters []map[string]any, errors map[string]string) map[string]any {
	responses := map[string]any{
		"200": response("Successful response", "application/json", schema),
	}
	for code, description := range errors {
		responses[code] = response(description, "text/plain", Schema{"type": "string"})
	}
	operation := map[string]any{"operationId": operationID, "summary": summary, "responses": responses}
	if len(parameters) != 0 {
		operation["parameters"] = parameters
	}
	return map[string]any{"get": operation}
}

func response(description, mediaType string, schema Schema) map[string]any {
	return map[string]any{
		"description": description,
		"content":     map[string]any{mediaType: map[string]any{"schema": schema}},
	}
}
