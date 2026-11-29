package gekkonet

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
	var result []byte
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
