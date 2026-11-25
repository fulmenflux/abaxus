package eventstore

// defaultProjectID is the project that owns rows written without one.
const defaultProjectID = "proj_default"

func projectOrDefault(id string) string {
	if id == "" {
		return defaultProjectID
	}
	return id
}
