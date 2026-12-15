package model

// StructurallyCompatible reports whether two type contracts describe the same
// vector space and numerical interpretation. Equal dimensions alone are never
// sufficient.
func StructurallyCompatible(left, right EmbeddingType) bool {
	return left.SpaceID == right.SpaceID &&
		left.Dimensions == right.Dimensions &&
		left.NumericalContract == right.NumericalContract
}
