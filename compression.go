package gekkonet

import "slices"

// rleEncode encodes data as (count, value) byte pairs.
func rleEncode(data []byte) []byte {
	result := make([]byte, 0, len(data))
	for idx := 0; idx < len(data); idx++ {
		count := byte(1)
		for count != 0xff && idx+1 < len(data) && data[idx] == data[idx+1] {
			idx++
			count++
		}
		result = append(result, count, data[idx])
	}
	return result
}

// rleDecode reverses rleEncode. A trailing odd byte is ignored.
func rleDecode(data []byte) []byte {
	n := 0
	for i := 0; i+1 < len(data); i += 2 {
		n += int(data[i])
	}
	result := make([]byte, 0, n)
	for idx := 0; idx+1 < len(data); idx += 2 {
		count, value := data[idx], data[idx+1]
		for range int(count) {
			result = append(result, value)
		}
	}
	return result
}

// deltaEncode xors every byte with the byte stride positions before it.
func deltaEncode(data []byte, stride int) []byte {
	result := make([]byte, len(data))
	for i := range data {
		if i < stride {
			result[i] = data[i]
		} else {
			result[i] = data[i] ^ data[i-stride]
		}
	}
	return result
}

// deltaDecode reverses deltaEncode.
func deltaDecode(data []byte, stride int) []byte {
	result := make([]byte, len(data))
	for i := range data {
		if i < stride {
			result[i] = data[i]
		} else {
			result[i] = data[i] ^ result[i-stride]
		}
	}
	return result
}

// packInputs delta+RLE encodes data, returning ok=false when that does not
// make it smaller.
func packInputs(data []byte, stride int) ([]byte, bool) {
	packed := rleEncode(deltaEncode(data, stride))
	if len(packed) < len(data) {
		return packed, true
	}
	return data, false
}

func unpackInputs(data []byte, stride int) ([]byte, bool) {
	if len(data)%2 != 0 {
		return nil, false
	}
	return deltaDecode(rleDecode(data), stride), true
}

// packScratch holds the buffers packInputsInto reuses between calls.
type packScratch struct{ delta, rle []byte }

// packInputsInto is packInputs without allocating in steady state. The
// result aliases data or the scratch buffers and is only valid until the
// next call.
func packInputsInto(sc *packScratch, data []byte, stride int) ([]byte, bool) {
	if len(data) == 0 {
		return data, false
	}
	sc.delta = slices.Grow(sc.delta[:0], len(data))[:len(data)]
	for i := range data {
		if i < stride {
			sc.delta[i] = data[i]
		} else {
			sc.delta[i] = data[i] ^ data[i-stride]
		}
	}
	// stop as soon as the encoding cannot be smaller than the input.
	out := sc.rle[:0]
	d := sc.delta
	for idx := 0; idx < len(d); idx++ {
		if len(out)+2 >= len(data) {
			sc.rle = out
			return data, false
		}
		count := byte(1)
		for count != 0xff && idx+1 < len(d) && d[idx] == d[idx+1] {
			idx++
			count++
		}
		out = append(out, count, d[idx])
	}
	sc.rle = out
	return out, true
}

// unpackInputsInto decodes into dst's backing array, growing it as needed.
func unpackInputsInto(dst, data []byte, stride int) ([]byte, bool) {
	if len(data)%2 != 0 {
		return dst, false
	}
	n := 0
	for i := 0; i < len(data); i += 2 {
		n += int(data[i])
	}
	out := slices.Grow(dst[:0], n)[:0]
	for i := 0; i < len(data); i += 2 {
		for range int(data[i]) {
			out = append(out, data[i+1])
		}
	}
	// delta decode in place, front to back.
	for i := stride; i < len(out); i++ {
		out[i] ^= out[i-stride]
	}
	return out, true
}
