package ormtest

func BackendName(quest bool) string {
	if quest {
		return "questdb"
	}
	return "postgres"
}
