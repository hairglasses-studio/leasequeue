package jsonl

// ValidateLine checks that line is a single object-shaped JSONL record and
// that requiredFields are present and non-null. It does not write anything.
func ValidateLine(line []byte, requiredFields ...string) error {
	_, err := validateExisting(line, requiredFields)
	return err
}

// ValidateRecord marshals rec and applies the same object/required-field
// checks used by AppendValidated.
func ValidateRecord(rec any, requiredFields ...string) error {
	_, err := encodeAndValidate(rec, requiredFields)
	return err
}
