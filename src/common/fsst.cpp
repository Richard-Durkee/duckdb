#include "duckdb/common/fsst.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"

namespace duckdb {

void FSSTPrimitives::ThrowInvalidCompressedString() {
	throw DataCorruptionException("Failed to decompress FSST string - escape code has no following byte");
}

void FSSTPrimitives::ThrowInvalidInlinedLength(idx_t decompressed_string_size) {
	throw DataCorruptionException("Corrupt database file: decoded FSST string of >=%llu bytes (should be <=%llu bytes)",
	                              decompressed_string_size, string_t::INLINE_LENGTH);
}

[[noreturn]] static void ThrowFSSTDecodedStringTooLarge() {
	throw DataCorruptionException("Failed to decompress FSST string - decoded size exceeds the output buffer");
}

string FSSTPrimitives::DecompressValue(void *duckdb_fsst_decoder, const char *compressed_string,
                                       const idx_t compressed_string_len, vector<unsigned char> &decompress_buffer) {
	D_ASSERT(!decompress_buffer.empty());
	auto compressed_string_ptr = reinterpret_cast<const unsigned char *>(compressed_string);
	auto fsst_decoder = static_cast<duckdb_fsst_decoder_t *>(duckdb_fsst_decoder);
	auto decompressed_string_size = duckdb_fsst_decompress(fsst_decoder, compressed_string_len, compressed_string_ptr,
	                                                       decompress_buffer.size(), decompress_buffer.data());
	if (decompressed_string_size == DUCKDB_FSST_DECOMPRESS_INVALID_INPUT) {
		ThrowInvalidCompressedString();
	}

	// The decoder reports the full string length even when the output buffer is too small.
	if (decompressed_string_size > decompress_buffer.size()) {
		ThrowFSSTDecodedStringTooLarge();
	}
	return string(char_ptr_cast(decompress_buffer.data()), decompressed_string_size);
}

//! The strings of one stream have at most this many compressed bytes together
static constexpr idx_t FSST_STREAM_SIZE = 4096;
//! Marks the literal byte of an escape, where no string can start or end
static constexpr uint32_t FSST_INSIDE_ESCAPE = NumericLimits<uint32_t>::Maximum();

//! The symbols with their lengths next to them, so that decoding a code reads one cache line
struct FSSTSymbol {
	uint64_t bytes;
	uint64_t length;
};

//! Decodes "size" compressed bytes into "target", which must have room for 8 bytes per compressed byte.
//! positions[i] is set to the number of bytes decoded before compressed byte i, for i up to and including "size".
//! Returns false if an escape code has no following byte.
static bool DecompressStream(const FSSTSymbol *__restrict symbols, const_data_ptr_t __restrict compressed,
                             const idx_t size, data_ptr_t __restrict target, uint32_t *__restrict positions) {
	idx_t out = 0;
	auto decode_symbol = [&](const idx_t position, const uint8_t code) {
		positions[position] = UnsafeNumericCast<uint32_t>(out);
		const auto symbol = symbols[code];
		memcpy(target + out, &symbol.bytes, sizeof(uint64_t));
		out += symbol.length;
	};
	idx_t i = 0;
	while (i < size) {
		if (i + sizeof(uint64_t) <= size) {
			const auto codes = Load<uint64_t>(compressed + i);
			const auto inverted = ~codes;
			// an escape code is 0xFF, so it is a zero byte in the inverted codes
			const auto has_escape = (inverted - 0x0101010101010101ULL) & ~inverted & 0x8080808080808080ULL;
			if (DUCKDB_LIKELY(has_escape == 0)) {
				for (idx_t k = 0; k < sizeof(uint64_t); k++) {
					decode_symbol(i + k, compressed[i + k]);
				}
				i += sizeof(uint64_t);
				continue;
			}
		}
		const auto end = MinValue<idx_t>(i + sizeof(uint64_t), size);
		while (i < end) {
			if (compressed[i] != FSST_ESC) {
				decode_symbol(i, compressed[i]);
				i++;
				continue;
			}
			if (i + 1 >= size) {
				return false;
			}
			positions[i] = UnsafeNumericCast<uint32_t>(out);
			positions[i + 1] = FSST_INSIDE_ESCAPE;
			target[out++] = compressed[i + 1];
			i += 2;
		}
	}
	positions[size] = UnsafeNumericCast<uint32_t>(out);
	return true;
}

void FSSTPrimitives::DecompressConsecutive(void *duckdb_fsst_decoder, ArenaAllocator &str_allocator,
                                           const_data_ptr_t compressed, const uint32_t *lengths, const idx_t count,
                                           const bool all_values_inlined, string_t *result) {
	const auto &decoder = *static_cast<const duckdb_fsst_decoder_t *>(duckdb_fsst_decoder);
	const auto max_length = all_values_inlined ? string_t::INLINE_LENGTH : string_t::MAX_STRING_SIZE;
	FSSTSymbol symbols[FSST_ESC];
	for (idx_t code = 0; code < FSST_ESC; code++) {
		memcpy(&symbols[code].bytes, &decoder.symbol[code], sizeof(uint64_t));
		symbols[code].length = decoder.len[code];
	}
	uint32_t positions[FSST_STREAM_SIZE + 1];
	idx_t next = 0;
	while (next < count) {
		const auto first = next;
		idx_t stream_size = 0;
		while (next < count && lengths[next] <= FSST_STREAM_SIZE - stream_size) {
			stream_size += lengths[next++];
		}
		if (next == first) {
			// too long to share a stream
			result[next] =
			    DecompressValue(duckdb_fsst_decoder, str_allocator, const_char_ptr_cast(compressed), lengths[next]);
			if (DUCKDB_UNLIKELY(result[next].GetSize() > max_length)) {
				ThrowInvalidInlinedLength(result[next].GetSize());
			}
			compressed += lengths[next++];
			continue;
		}
		if (stream_size == 0) {
			std::fill(result + first, result + next, string_t(nullptr, 0));
			continue;
		}
		const auto target_size = stream_size * sizeof(uint64_t);
		const auto target = str_allocator.Allocate(target_size);
		if (!DecompressStream(symbols, compressed, stream_size, target, positions)) {
			ThrowInvalidCompressedString();
		}
		idx_t compressed_offset = 0;
		uint32_t start = 0;
		for (idx_t i = first; i < next; i++) {
			compressed_offset += lengths[i];
			const auto end = positions[compressed_offset];
			if (DUCKDB_UNLIKELY(end == FSST_INSIDE_ESCAPE)) {
				ThrowInvalidCompressedString();
			}
			if (DUCKDB_UNLIKELY(end - start > max_length)) {
				ThrowInvalidInlinedLength(end - start);
			}
			result[i] = string_t(const_char_ptr_cast(target + start), end - start);
			start = end;
		}
		// inlined strings do not point into the decompressed bytes
		str_allocator.ShrinkHead(all_values_inlined ? target_size : target_size - start);
		compressed += stream_size;
	}
}

} // namespace duckdb
