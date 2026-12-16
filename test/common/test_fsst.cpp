#include "catch.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/fsst.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "fsst.h"

using namespace duckdb;

namespace {

struct FSSTEncoderDeleter {
	void operator()(duckdb_fsst_encoder_t *encoder) const {
		duckdb_fsst_destroy(encoder);
	}
};

vector<uint8_t> GreedyFSST(const vector<uint8_t> &input, const duckdb_fsst_decoder_t &decoder) {
	vector<uint8_t> result;
	for (idx_t offset = 0; offset < input.size();) {
		idx_t match_length = 0;
		uint8_t match_code = FSST_ESC;
		for (idx_t code = 0; code < FSST_ESC; code++) {
			auto length = decoder.len[code];
			if (length > match_length && length <= input.size() - offset &&
			    memcmp(input.data() + offset, &decoder.symbol[code], length) == 0) {
				match_length = length;
				match_code = NumericCast<uint8_t>(code);
			}
		}
		result.push_back(match_code);
		if (match_length == 0) {
			result.push_back(input[offset++]);
		} else {
			offset += match_length;
		}
	}
	return result;
}

//! Code c stands for the (c % 8) + 1 bytes c, c + 1, ...
duckdb_fsst_decoder_t MakeDecoder() {
	duckdb_fsst_decoder_t decoder;
	memset(&decoder, 0, sizeof(decoder));
	for (idx_t code = 0; code < FSST_ESC; code++) {
		uint8_t symbol[8];
		for (idx_t i = 0; i < 8; i++) {
			symbol[i] = static_cast<uint8_t>(code + i);
		}
		memcpy(&decoder.symbol[code], symbol, sizeof(symbol));
		decoder.len[code] = static_cast<uint8_t>(code % 8 + 1);
	}
	return decoder;
}

vector<string> DecompressConsecutive(const vector<uint8_t> &compressed, const vector<uint32_t> &lengths,
                                     bool all_values_inlined) {
	auto decoder = MakeDecoder();
	ArenaAllocator allocator(Allocator::DefaultAllocator());
	vector<string_t> strings(lengths.size());
	FSSTPrimitives::DecompressConsecutive(&decoder, allocator, compressed.data(), lengths.data(), lengths.size(),
	                                      all_values_inlined, strings.data());
	vector<string> result;
	for (auto &str : strings) {
		result.push_back(str.GetString());
	}
	return result;
}

} // namespace

TEST_CASE("FSST uses the longest symbol across former chunk boundaries", "[fsst]") {
	const string pattern = "abcdefgh";
	vector<uint8_t> training(32768);
	for (idx_t i = 0; i < training.size(); i++) {
		training[i] = static_cast<uint8_t>(pattern[i % pattern.size()]);
	}
	auto training_size = training.size();
	auto training_ptr = training.data();
	unique_ptr<duckdb_fsst_encoder_t, FSSTEncoderDeleter> encoder(
	    duckdb_fsst_create(1, &training_size, &training_ptr, 0));
	REQUIRE(encoder);
	auto decoder = duckdb_fsst_decoder(encoder.get());

	// Ensure a multi-byte symbol crosses byte 511 in the long inputs.
	bool has_full_symbol = false;
	for (idx_t code = 0; code < FSST_ESC; code++) {
		if (decoder.len[code] == pattern.size() && memcmp(&decoder.symbol[code], pattern.data(), pattern.size()) == 0) {
			has_full_symbol = true;
		}
	}
	REQUIRE(has_full_symbol);

	for (idx_t length : {0, 1, 7, 8, 9, 510, 511, 512, 513, 520, 528, 1022, 1023, 1024, 1025, 4096}) {
		for (idx_t start = 0; start < pattern.size(); start++) {
			CAPTURE(length, start);
			// Keep the address valid for an empty input, too.
			vector<uint8_t> input(length ? length : 1);
			for (idx_t i = 0; i < length; i++) {
				input[i] = static_cast<uint8_t>(pattern[(i + start) % pattern.size()]);
			}
			auto input_ptr = input.data();
			auto input_size = input.size();
			if (length == 0) {
				input_size = 0;
			}
			vector<uint8_t> compressed(2 * length + 7);
			auto compressed_size = compressed.size();
			uint8_t *compressed_ptr = nullptr;
			REQUIRE(duckdb_fsst_compress(encoder.get(), 1, &input_size, &input_ptr, compressed.size(),
			                             compressed.data(), &compressed_size, &compressed_ptr) == 1);
			input.resize(length);
			compressed.resize(compressed_size);
			REQUIRE(compressed == GreedyFSST(input, decoder));

			vector<uint8_t> decoded(length + 8);
			REQUIRE(duckdb_fsst_decompress(&decoder, compressed.size(), compressed.data(), decoded.size(),
			                               decoded.data()) == length);
			decoded.resize(length);
			REQUIRE(decoded == input);
		}
	}
}

TEST_CASE("FSSTPrimitives::DecompressValue handles padding, chunk rollovers, escapes, and errors", "[fsst]") {
	const string pattern = "abcdefgh";
	vector<uint8_t> training(32768);
	for (idx_t i = 0; i < training.size(); i++) {
		training[i] = static_cast<uint8_t>(pattern[i % pattern.size()]);
	}
	auto training_size = training.size();
	auto training_ptr = training.data();
	unique_ptr<duckdb_fsst_encoder_t, FSSTEncoderDeleter> encoder(
	    duckdb_fsst_create(1, &training_size, &training_ptr, 0));
	REQUIRE(encoder);
	auto decoder = duckdb_fsst_decoder(encoder.get());

	// Cover empty, inlined, short non-inlined (<4 compressed bytes), escaped bytes, and multi-word strings.
	const vector<idx_t> lengths {0, 1, 7, 11, 12, 13, 15, 16, 23, 24, 30, 32, 33, 63, 80, 250};
	vector<string> expected;
	vector<vector<uint8_t>> compressed_inputs;
	idx_t expected_arena_bytes = 0;
	for (idx_t rep = 0; rep < 4; rep++) {
		for (idx_t length : lengths) {
			string s(length, '\0');
			for (idx_t i = 0; i < length; i++) {
				// Inject out-of-alphabet bytes on odd reps to exercise FSST_ESC handling.
				if ((rep & 1) && i % 7 == 3) {
					s[i] = 'Z';
				} else {
					s[i] = pattern[(i + rep) % pattern.size()];
				}
			}
			vector<uint8_t> compressed;
			if (length > 0) {
				compressed.resize(2 * length + 7);
				size_t in_size = s.size();
				auto in_ptr = reinterpret_cast<unsigned char *>(&s[0]);
				size_t out_size = compressed.size();
				unsigned char *out_ptr = nullptr;
				REQUIRE(duckdb_fsst_compress(encoder.get(), 1, &in_size, &in_ptr, compressed.size(), compressed.data(),
				                             &out_size, &out_ptr) == 1);
				compressed.resize(out_size);
			}
			if (length > string_t::INLINE_LENGTH) {
				expected_arena_bytes += length;
			}
			expected.push_back(std::move(s));
			compressed_inputs.push_back(std::move(compressed));
		}
	}

	SECTION("Decodes across multiple ArenaChunk rollovers with exact arena usage") {
		ArenaAllocator arena(Allocator::DefaultAllocator(), 64);
		vector<string_t> decoded;
		decoded.reserve(expected.size());
		for (const auto &comp : compressed_inputs) {
			const auto comp_ptr = comp.empty() ? "" : const_char_ptr_cast(comp.data());
			decoded.push_back(FSSTPrimitives::DecompressValue(&decoder, arena, comp_ptr, comp.size()));
		}
		REQUIRE(arena.GetHead());
		REQUIRE(arena.GetHead()->next);
		REQUIRE(arena.SizeInBytes() == expected_arena_bytes);
		for (idx_t i = 0; i < expected.size(); i++) {
			REQUIRE(decoded[i].GetString() == expected[i]);
		}
	}

	SECTION("Empty input does not allocate from the arena") {
		ArenaAllocator arena(Allocator::DefaultAllocator(), 64);
		auto empty = FSSTPrimitives::DecompressValue(&decoder, arena, "", 0);
		REQUIRE(empty.GetSize() == 0);
		REQUIRE(arena.IsEmpty());
		REQUIRE(arena.SizeInBytes() == 0);
	}

	SECTION("Corrupt trailing escape throws without advancing the arena") {
		ArenaAllocator arena(Allocator::DefaultAllocator(), 64);
		const uint8_t corrupt[] = {FSST_ESC};
		const auto &valid = compressed_inputs.back();
		auto first = FSSTPrimitives::DecompressValue(&decoder, arena, const_char_ptr_cast(valid.data()), valid.size());
		REQUIRE(first.GetString() == expected.back());
		const idx_t valid_bytes = expected.back().size() > string_t::INLINE_LENGTH ? expected.back().size() : 0;
		REQUIRE(arena.SizeInBytes() == valid_bytes);

		REQUIRE_THROWS_WITH(
		    FSSTPrimitives::DecompressValue(&decoder, arena, const_char_ptr_cast(corrupt), sizeof(corrupt)),
		    Catch::Contains("escape code has no following byte"));
		REQUIRE(arena.SizeInBytes() == valid_bytes);

		// Interleaved allocations and subsequent decodes remain valid after an error.
		auto extra = arena.Allocate(16);
		memset(extra, 0xAB, 16);
		auto second = FSSTPrimitives::DecompressValue(&decoder, arena, const_char_ptr_cast(valid.data()), valid.size());
		REQUIRE(second.GetString() == expected.back());
		REQUIRE(arena.SizeInBytes() == valid_bytes * 2 + 16);
	}
}

TEST_CASE("FSST strings decoded as one stream match strings decoded one by one", "[fsst]") {
	auto decoder = MakeDecoder();
	uint32_t state = 42;
	auto next_random = [&]() {
		state = state * 1664525 + 1013904223;
		return state >> 16;
	};
	for (idx_t escape_percentage : {0, 2, 50, 100}) {
		vector<uint8_t> compressed;
		vector<uint32_t> lengths;
		vector<string> expected;
		for (idx_t i = 0; i < 3000; i++) {
			// mostly short strings, some empty ones, and some that are too long to share a stream
			const idx_t symbol_count = i % 500 == 499 ? 4000 + next_random() % 1000 : next_random() % 20;
			const auto offset = compressed.size();
			for (idx_t k = 0; k < symbol_count; k++) {
				if (next_random() % 100 < escape_percentage) {
					compressed.push_back(FSST_ESC);
					// the literal can be the escape code itself
					compressed.push_back(static_cast<uint8_t>(next_random() % 4 ? next_random() % 256 : FSST_ESC));
				} else {
					compressed.push_back(static_cast<uint8_t>(next_random() % FSST_ESC));
				}
			}
			const auto length = compressed.size() - offset;
			vector<uint8_t> decoded(length * 8 + 8);
			const auto decoded_size =
			    duckdb_fsst_decompress(&decoder, length, compressed.data() + offset, decoded.size(), decoded.data());
			lengths.push_back(NumericCast<uint32_t>(length));
			expected.emplace_back(const_char_ptr_cast(decoded.data()), decoded_size);
		}
		CAPTURE(escape_percentage);
		REQUIRE(DecompressConsecutive(compressed, lengths, false) == expected);
	}
}

// nothing is inlined with DUCKDB_DEBUG_NO_INLINE
#ifndef DUCKDB_DEBUG_NO_INLINE
TEST_CASE("Corrupt FSST strings are rejected when decoded as one stream", "[fsst]") {
	// codes 0 and 7 stand for one and eight bytes
	REQUIRE(DecompressConsecutive({0, FSST_ESC, 'x', 7}, {1, 2, 1}, true).size() == 3);
	// a string ends between an escape code and its literal
	REQUIRE_THROWS_MATCHES(
	    DecompressConsecutive({0, FSST_ESC, 'x', 7}, {2, 1, 1}, false), std::exception,
	    ExceptionMatches(ExceptionType::DATA_CORRUPTION, Catch::Contains("escape code has no following byte")));
	// the last string ends with an escape code
	REQUIRE_THROWS_MATCHES(
	    DecompressConsecutive({0, 7, FSST_ESC}, {1, 2}, false), std::exception,
	    ExceptionMatches(ExceptionType::DATA_CORRUPTION, Catch::Contains("escape code has no following byte")));
	// sixteen bytes do not fit in an inlined string
	REQUIRE(DecompressConsecutive({0, 7, 7}, {1, 2}, false)[1].size() == 16);
	REQUIRE_THROWS_MATCHES(DecompressConsecutive({0, 7, 7}, {1, 2}, true), std::exception,
	                       ExceptionMatches(ExceptionType::DATA_CORRUPTION, Catch::Contains("should be <=12 bytes")));
	// also for strings that are decoded on their own
	REQUIRE_THROWS_MATCHES(DecompressConsecutive(vector<uint8_t>(5000, 7), {5000}, true), std::exception,
	                       ExceptionMatches(ExceptionType::DATA_CORRUPTION, Catch::Contains("should be <=12 bytes")));
}
#endif
