package hnsw

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const navigationProjectionDomain = "mycel/hnsw/global-navigation-projection/v1"

// navigationProjection is a qualification-only deterministic Fast
// Johnson-Lindenstrauss candidate. No serving path selects it until the Phase
// 6H.8A matrix qualifies a representation.
type navigationProjection struct {
	inputDimensions  int
	outputDimensions int
	paddedDimensions int
	signs            []int8
	coordinates      []uint32
	scale            float64
}

// signedInt8NavigationVector is a qualification-only symmetric quantization
// candidate. The scale and codes are navigation data, never score authority.
type signedInt8NavigationVector struct {
	values []int8
	scale  float32
}

func newNavigationProjection(inputDimensions, outputDimensions int, configurationFingerprint string) (*navigationProjection, error) {
	if inputDimensions <= 0 || inputDimensions > int(MaximumDimensions) {
		return nil, fmt.Errorf("%w: projection input dimensions must be between 1 and %d", ErrInvalidConfiguration, MaximumDimensions)
	}
	if outputDimensions <= 0 || outputDimensions > inputDimensions {
		return nil, fmt.Errorf("%w: projection output dimensions must be between 1 and input dimensions", ErrInvalidConfiguration)
	}
	if configurationFingerprint == "" {
		return nil, fmt.Errorf("%w: projection configuration fingerprint is required", ErrInvalidConfiguration)
	}
	paddedDimensions := nextProjectionPowerOfTwo(inputDimensions)
	seed := sha256.Sum256([]byte(navigationProjectionDomain + "\x00" + configurationFingerprint))
	signSeed := sha256.Sum256(appendDomainByte(seed, 0x01))
	coordinateSeed := sha256.Sum256(appendDomainByte(seed, 0x02))
	signGenerator := projectionGenerator{state: binary.LittleEndian.Uint64(signSeed[:8])}
	coordinateGenerator := projectionGenerator{state: binary.LittleEndian.Uint64(coordinateSeed[:8])}
	if signGenerator.state == 0 {
		signGenerator.state = 0x9e3779b97f4a7c15
	}
	if coordinateGenerator.state == 0 {
		coordinateGenerator.state = 0xbf58476d1ce4e5b9
	}
	signs := make([]int8, inputDimensions)
	for index := range signs {
		signs[index] = 1
		if signGenerator.next()&1 != 0 {
			signs[index] = -1
		}
	}
	permutation := make([]uint32, paddedDimensions)
	for index := range permutation {
		permutation[index] = uint32(index)
	}
	for index := len(permutation) - 1; index > 0; index-- {
		other := int(coordinateGenerator.next() % uint64(index+1))
		permutation[index], permutation[other] = permutation[other], permutation[index]
	}
	coordinates := append([]uint32(nil), permutation[:outputDimensions]...)
	return &navigationProjection{
		inputDimensions: inputDimensions, outputDimensions: outputDimensions, paddedDimensions: paddedDimensions,
		signs: signs, coordinates: coordinates, scale: 1 / math.Sqrt(float64(outputDimensions)),
	}, nil
}

func (projection *navigationProjection) project(vector []float32) ([]float32, error) {
	if projection == nil {
		return nil, errors.New("hnsw: navigation projection is nil")
	}
	out := make([]float32, projection.outputDimensions)
	scratch := make([]float64, projection.paddedDimensions)
	if err := projection.projectInto(vector, out, scratch); err != nil {
		return nil, err
	}
	return out, nil
}

func (projection *navigationProjection) projectInto(vector []float32, out []float32, scratch []float64) error {
	if projection == nil {
		return errors.New("hnsw: navigation projection is nil")
	}
	if len(vector) != projection.inputDimensions {
		return fmt.Errorf("%w: projection vector dimensions %d want %d", ErrInvalidEntry, len(vector), projection.inputDimensions)
	}
	if len(out) != projection.outputDimensions || len(scratch) != projection.paddedDimensions {
		return fmt.Errorf("%w: projection destination or workspace has invalid dimensions", ErrInvalidConfiguration)
	}
	clear(scratch)
	for index, value := range vector {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return fmt.Errorf("%w: projection vector contains a non-finite component", ErrInvalidEntry)
		}
		scratch[index] = float64(value) * float64(projection.signs[index])
	}
	for width := 1; width < projection.paddedDimensions; width *= 2 {
		block := width * 2
		for start := 0; start < projection.paddedDimensions; start += block {
			for offset := 0; offset < width; offset++ {
				leftIndex, rightIndex := start+offset, start+offset+width
				left, right := scratch[leftIndex], scratch[rightIndex]
				scratch[leftIndex] = left + right
				scratch[rightIndex] = left - right
			}
		}
	}
	for index, coordinate := range projection.coordinates {
		out[index] = float32(scratch[coordinate] * projection.scale)
	}
	return nil
}

func quantizeSignedInt8Navigation(values []float32) (signedInt8NavigationVector, error) {
	if len(values) == 0 {
		return signedInt8NavigationVector{}, fmt.Errorf("%w: navigation values are required", ErrInvalidEntry)
	}
	maximum := 0.0
	for _, value := range values {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return signedInt8NavigationVector{}, fmt.Errorf("%w: navigation values contain a non-finite component", ErrInvalidEntry)
		}
		absolute := math.Abs(float64(value))
		if absolute > maximum {
			maximum = absolute
		}
	}
	encoded := signedInt8NavigationVector{values: make([]int8, len(values)), scale: 1}
	if maximum == 0 {
		return encoded, nil
	}
	encoded.scale = float32(maximum / 127)
	if encoded.scale <= 0 || math.IsNaN(float64(encoded.scale)) || math.IsInf(float64(encoded.scale), 0) {
		return signedInt8NavigationVector{}, fmt.Errorf("%w: navigation scale is invalid", ErrInvalidEntry)
	}
	inverse := 1 / float64(encoded.scale)
	for index, value := range values {
		quantized := math.RoundToEven(float64(value) * inverse)
		if quantized > 127 {
			quantized = 127
		}
		if quantized < -127 {
			quantized = -127
		}
		encoded.values[index] = int8(quantized)
	}
	return encoded, nil
}

func signedInt8NavigationScore(left, right signedInt8NavigationVector) (float64, error) {
	if len(left.values) == 0 || len(left.values) != len(right.values) {
		return 0, fmt.Errorf("%w: signed-int8 navigation dimensions do not match", ErrInvalidEntry)
	}
	for _, scale := range []float32{left.scale, right.scale} {
		if scale <= 0 || math.IsNaN(float64(scale)) || math.IsInf(float64(scale), 0) {
			return 0, fmt.Errorf("%w: signed-int8 navigation scale is invalid", ErrInvalidEntry)
		}
	}
	var dot int64
	for index := range left.values {
		dot += int64(left.values[index]) * int64(right.values[index])
	}
	return float64(dot) * float64(left.scale) * float64(right.scale), nil
}

func appendDomainByte(seed [sha256.Size]byte, value byte) []byte {
	raw := make([]byte, 0, len(seed)+1)
	raw = append(raw, seed[:]...)
	return append(raw, value)
}

func nextProjectionPowerOfTwo(value int) int {
	out := 1
	for out < value {
		out *= 2
	}
	return out
}

type projectionGenerator struct{ state uint64 }

func (generator *projectionGenerator) next() uint64 {
	value := generator.state
	value ^= value >> 12
	value ^= value << 25
	value ^= value >> 27
	generator.state = value
	return value * 0x2545f4914f6cdd1d
}
