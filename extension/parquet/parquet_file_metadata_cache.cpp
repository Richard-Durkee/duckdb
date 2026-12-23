#include "parquet_file_metadata_cache.hpp"

#include <memory>
#include <unordered_map>
#include <utility>

#include "duckdb/common/enums/cache_validation_mode.hpp"
#include "duckdb/common/encryption_state.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/storage/external_file_cache/external_file_cache.hpp"
#include "duckdb/storage/external_file_cache/external_file_cache_util.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "parquet_crypto.hpp"

namespace duckdb {

//! A list is allocated in full before its elements are read, so a footer with a byte per declared element would
//! otherwise get about a thousand bytes of memory per byte of the file. A column chunk, the largest element, takes less
//! than that, and writers spend tens of bytes on each, which keeps their footers within this factor
static constexpr idx_t METADATA_MEMORY_PER_FOOTER_BYTE = 128;
//! Fixed allowance for small footers, for which the factor above leaves too little room
static constexpr idx_t MINIMUM_METADATA_MEMORY = idx_t(64) * 1024 * 1024;

struct ParquetMetadataAllocatorData : public PrivateAllocatorData {
	ParquetMetadataAllocatorData(Allocator &parent, const string &file_path, idx_t footer_len)
	    : parent(parent), file_path(file_path), footer_len(footer_len),
	      remaining(MaxValue(MINIMUM_METADATA_MEMORY, footer_len * METADATA_MEMORY_PER_FOOTER_BYTE)) {
	}

	Allocator &parent;
	const string file_path;
	const idx_t footer_len;
	idx_t remaining;
};

static data_ptr_t ParquetMetadataAllocate(PrivateAllocatorData *private_data, idx_t size) {
	auto &data = private_data->Cast<ParquetMetadataAllocatorData>();
	if (size > data.remaining) {
		throw InvalidInputException("Failed to read Parquet file \"%s\": the footer of %llu bytes declares more "
		                            "metadata than a footer of that size can hold",
		                            data.file_path, data.footer_len);
	}
	data.remaining -= size;
	return data.parent.AllocateData(size);
}

static void ParquetMetadataFree(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t size) {
	private_data->Cast<ParquetMetadataAllocatorData>().parent.FreeData(pointer, size);
}

static data_ptr_t ParquetMetadataReallocate(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t old_size,
                                            idx_t size) {
	auto &data = private_data->Cast<ParquetMetadataAllocatorData>();
	return data.parent.ReallocateData(pointer, old_size, size);
}

ParquetMetadata::ParquetMetadata(Allocator &parent_allocator, const string &file_path, idx_t footer_len)
    : allocator(ParquetMetadataAllocate, ParquetMetadataFree, ParquetMetadataReallocate,
                make_uniq<ParquetMetadataAllocatorData>(parent_allocator, file_path, footer_len)),
      arena(allocator), file_metadata(arena) {
}

void ParquetMetadata::FinishLoading() {
	allocator.GetPrivateData()->Cast<ParquetMetadataAllocatorData>().remaining = NumericLimits<idx_t>::Maximum();
}

ParquetFileMetadataCache::ParquetFileMetadataCache(unique_ptr<ParquetMetadata> metadata_p, CachingFileHandle &handle,
                                                   unique_ptr<GeoParquetFileMetadata> geo_metadata,
                                                   unique_ptr<FileCryptoMetaData> crypto_metadata,
                                                   string encryption_key_hash_p, idx_t footer_size)
    : metadata(std::move(metadata_p)), geo_metadata(std::move(geo_metadata)),
      crypto_metadata(std::move(crypto_metadata)), encryption_key_hash(std::move(encryption_key_hash_p)),
      footer_size(footer_size), last_modified(handle.GetLastModifiedTime()), version_tag(handle.GetVersionTag()) {
}

string ParquetFileMetadataCache::ObjectType() {
	return "parquet_metadata";
}

string ParquetFileMetadataCache::GetObjectType() {
	return ObjectType();
}

optional_idx ParquetFileMetadataCache::GetEstimatedCacheMemory() const {
	// Base memory consumption
	idx_t memory = sizeof(*this);

	if (metadata) {
		memory += sizeof(duckdb_parquet::FileMetaData) + metadata->arena.AllocationSize();
	}
	if (geo_metadata) {
		memory +=
		    sizeof(GeoParquetFileMetadata) + geo_metadata->GetColumnMeta().size() * sizeof(GeoParquetColumnMetadata);
	}
	if (crypto_metadata) {
		memory += sizeof(FileCryptoMetaData);
	}

	memory += footer_size;
	memory += encryption_key_hash.size();
	memory += version_tag.size();

	return memory;
}

bool ParquetFileMetadataCache::IsEncrypted() const {
	return crypto_metadata != nullptr;
}

bool ParquetFileMetadataCache::CanUseMetadataStatistics(const shared_ptr<ParquetEncryptionConfig> &encryption_config,
                                                        optional_ptr<const string> provided_key_hash) const {
	if (!IsEncrypted()) {
		// This can run from planner paths before ParquetReader validates the encryption configuration.
		return !encryption_config;
	}
	if (!encryption_config || !provided_key_hash) {
		return false;
	}
	return encryption_key_hash == *provided_key_hash;
}

string ParquetFileMetadataCache::CreateEncryptionKeyHash(const ParquetEncryptionConfig &encryption_config,
                                                         const EncryptionUtil &encryption_util) {
	string result(CryptoHash::GetHexDigestSize(CryptoHashFunction::SHA256), '\0');
	const auto &footer_key = encryption_config.GetFooterKey();
	encryption_util.HashHex(CryptoHashFunction::SHA256, const_data_ptr_cast(footer_key.data()), footer_key.size(),
	                        &result[0]);
	return result;
}

bool ParquetFileMetadataCache::IsValid(CachingFileHandle &new_handle) const {
	return ExternalFileCache::IsValid(new_handle.Validate(), version_tag, last_modified, new_handle.GetVersionTag(),
	                                  new_handle.GetLastModifiedTime());
}

ParquetCacheValidity ParquetFileMetadataCache::IsValid(const OpenFileInfo &info, ClientContext &context) const {
	CacheValidationMode validation_mode =
	    ExternalFileCacheUtil::GetCacheValidationMode(info, &context.GetContext(), *context.db);
	if (validation_mode == CacheValidationMode::NO_VALIDATION) {
		return ParquetCacheValidity::VALID;
	}
	if (validation_mode == CacheValidationMode::VALIDATE_REMOTE && !FileSystem::IsRemoteFile(info.path)) {
		return ParquetCacheValidity::VALID;
	}
	if (info.extended_info == nullptr) {
		return ParquetCacheValidity::UNKNOWN;
	}

	const auto &extended_info = *info.extended_info;
	timestamp_t new_last_modified;
	if (!extended_info.TryGetOption("last_modified", new_last_modified)) {
		return ParquetCacheValidity::UNKNOWN;
	}
	string new_etag;
	extended_info.TryGetOption("etag", new_etag);

	if (ExternalFileCache::IsValid(/*validate=*/true, version_tag, last_modified, new_etag, new_last_modified)) {
		return ParquetCacheValidity::VALID;
	}
	return ParquetCacheValidity::INVALID;
}

} // namespace duckdb
