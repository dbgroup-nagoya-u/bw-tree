/*
 * Copyright 2026 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// the corresponding header
#include "dbgroup/index/bw_tree/bw_tree.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index/bulkload.hpp>
#include <dbgroup/index/utility.hpp>  // IWYU pragma: keep (specializes IsVarLenData)
#include <dbgroup/memory/epoch_based_gc.hpp>
#include <dbgroup/memory/mapping_table.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index
{
namespace bw_tree::test
{
/**
 * @brief A user-defined variable-length key that may include null characters.
 *
 * The length of a key consists of the lengths of this header and data. This
 * class is packed because keys compared in place must not require alignment.
 */
struct [[gnu::packed]] BinKey {
  /// @brief The length of the following data.
  uint32_t len{};
};

}  // namespace bw_tree::test

/**
 * @brief Treat C strings as variable-length keys in this test.
 *
 * @retval true always.
 */
template <>
constexpr auto
IsVarLenData<char*>() noexcept  //
    -> bool
{
  return true;
}

/**
 * @brief Treat user-defined keys as variable-length ones in this test.
 *
 * @retval true always.
 */
template <>
constexpr auto
IsVarLenData<bw_tree::test::BinKey*>() noexcept  //
    -> bool
{
  return true;
}

namespace bw_tree::test
{
/*############################################################################*
 * Global classes
 *############################################################################*/

/**
 * @brief A comparator for C strings.
 *
 */
struct VarComp {
  auto
  operator()(  //
      const char* const a,
      const char* const b) const noexcept  //
      -> bool
  {
    return std::strcmp(a, b) < 0;
  }
};

/**
 * @brief A comparator for user-defined keys.
 *
 */
struct BinComp {
  auto
  operator()(  //
      const BinKey* const a,
      const BinKey* const b) const noexcept  //
      -> bool
  {
    return Compare(a + 1, a->len, b + 1, b->len) < 0;
  }

  /**
   * @brief Compare the data of keys, and shorter keys precede longer ones if
   * they have the same prefix.
   */
  static auto
  Compare(  //
      const void* const a,
      const size_t a_len,
      const void* const b,
      const size_t b_len) noexcept  //
      -> int
  {
    const auto cmp = std::memcmp(a, b, std::min(a_len, b_len));
    if (cmp != 0) return cmp;
    return static_cast<int>(a_len > b_len) - static_cast<int>(a_len < b_len);
  }
};

/**
 * @brief A comparator for user-defined keys with in-place comparison.
 *
 */
struct InPlaceBinComp : public BinComp {
  static auto
  CompareInPlace(  //
      const BinKey* const key,
      const size_t key_len,
      const void* const index_key,
      const size_t index_key_len) noexcept  //
      -> int
  {
    ++call_num_;
    constexpr auto kHeader = sizeof(BinKey);
    if (index_key_len < kHeader) return 1;      // corrupted
    return Compare(key + 1, key_len - kHeader,  //
                   static_cast<const std::byte*>(index_key) + kHeader, index_key_len - kHeader);
  }

  /// @brief The number of times of in-place comparison.
  static inline thread_local size_t call_num_{};
};
static_assert(!InPlaceComparable<BinComp, BinKey*>);
static_assert(InPlaceComparable<InPlaceBinComp, BinKey*>);

/**
 * @brief A fixed-length binary key.
 *
 * @tparam kKeySize The size of this key.
 */
template <size_t kKeySize>
struct FixedKey {
  /// @brief Binary data compared in lexicographical order.
  std::array<uint8_t, kKeySize> data{};
};

/**
 * @brief A comparator for fixed-length binary keys with in-place comparison.
 *
 * @tparam Key A key class.
 */
template <class Key>
struct InPlaceFixedComp {
  auto
  operator()(  //
      const Key& a,
      const Key& b) const noexcept  //
      -> bool
  {
    return a.data < b.data;
  }

  static auto
  CompareInPlace(  //
      const Key& key,
      const size_t key_len,
      const void* const index_key,
      const size_t index_key_len) noexcept  //
      -> int
  {
    ++call_num_;
    return std::memcmp(key.data.data(), index_key, std::min(key_len, index_key_len));
  }

  /// @brief The number of times of in-place comparison.
  static inline thread_local size_t call_num_{};
};
static_assert(InPlaceComparable<InPlaceFixedComp<FixedKey<64>>, FixedKey<64>>);

/**
 * @brief A payload class that is too large for small pages.
 *
 */
struct LargePayload {
  /// @brief The size of this payload.
  static constexpr size_t kSize = 200;

  /// @brief An actual payload.
  std::array<std::byte, kSize> data{};
};

/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of records for tests over multiple nodes.
constexpr size_t kRecNum = 10000;

/// @brief The number of records read before moving or destructing iterators.
constexpr size_t kHalfNum = kRecNum / 2;

/// @brief The length of fixed-length keys and payloads.
constexpr size_t kLen = sizeof(uint64_t);

/// @brief The length of records with fixed-length keys and payloads (or page
/// IDs) in bulkloaded nodes.
constexpr size_t kFixRecLen = 2 * kLen + sizeof(component::Metadata);

/// @brief The page size for testing small nodes.
constexpr size_t kSmallPageSize = 512;

/// @brief The page size for testing builders.
constexpr size_t kPageSize = 1024;

/// @brief The page size for variable-length keys and payloads.
constexpr size_t kLargePageSize = 2048;

/// @brief The size threshold for invoking a merge-operation in builder tests.
constexpr size_t kMinNodeSize = kPageSize / 8;

/// @brief The maximum size of merged nodes in builder tests.
constexpr size_t kMaxMergedSize = kPageSize / 4;

/// @brief The length of variable-length payloads written at first.
constexpr size_t kVarPayLen = 8;

/// @brief The number of user-defined keys that have the same prefix.
constexpr uint32_t kBinPadNum = 4;

/// @brief The number of threads for multi-threaded bulkloading.
constexpr size_t kBulkThreadNum = 4;

/// @brief The number of entries for each thread to use all the given threads.
constexpr size_t kMinEntriesPerThread = 1;

/// @brief The flag for forward scans.
constexpr bool kForward = true;

/// @brief The flag for backward scans.
constexpr bool kBackward = false;

/*############################################################################*
 * Global type aliases
 *############################################################################*/

/// @brief A garbage collector for Bw-trees.
using GC = AddBwTreeTargets_t<::dbgroup::memory::EpochBasedGC<>>;

/// @brief A mapping table that can be shared among Bw-trees.
using MappingTable = ::dbgroup::memory::MappingTable<GC>;

/// @brief A Bw-tree with fixed-length keys and payloads.
using Index = BwTree<uint64_t, uint64_t>;

/// @brief A wrapper of `Index` for fixed-length payloads.
using FixLenIndex = BwTreeFixLen<uint64_t, uint64_t>;

/// @brief A Bw-tree with `uint32_t` deltas.
using DeltaIndex = BwTree<uint64_t, uint64_t, std::less<>, GC, uint32_t>;

/// @brief A wrapper of `DeltaIndex` for fixed-length payloads.
using FixLenDeltaIndex = BwTreeFixLen<uint64_t, uint64_t, std::less<>, GC, uint32_t>;

/// @brief A Bw-tree with variable-length payloads.
using VarPayIndex = BwTree<uint64_t, std::byte*>;

/// @brief A Bw-tree with variable-length payloads and `uint32_t` deltas.
using VarDeltaIndex = BwTree<uint64_t, std::byte*, std::less<>, GC, uint32_t>;

/// @brief A Bw-tree with variable-length keys.
using VarKeyIndex = BwTree<char*, uint64_t, VarComp>;

/// @brief A Bw-tree with variable-length keys and payloads.
using VarIndex = BwTree<char*, std::byte*, VarComp>;

/// @brief A Bw-tree with large payloads.
using LargePayIndex = BwTree<uint64_t, LargePayload>;

/// @brief An entry for bulkloading fixed-length keys and payloads.
using Entry = std::tuple<uint64_t, uint64_t>;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @param id The identifier of a key.
 * @return The buffer of a user-defined key.
 * @note The order of keys is the same as that of identifiers. Every
 * `kBinPadNum` keys have the same prefix and differ only in the number of
 * trailing null characters.
 */
auto
MakeBinKey(             //
    const uint32_t id)  //
    -> std::vector<BinKey>
{
  const auto prefix = id / kBinPadNum;
  const std::array<uint8_t, sizeof(uint32_t) + kBinPadNum> data{
      static_cast<uint8_t>(prefix >> 24U), static_cast<uint8_t>(prefix >> 16U),
      static_cast<uint8_t>(prefix >> 8U), static_cast<uint8_t>(prefix)};

  std::vector<BinKey> key(1 + (data.size() / sizeof(BinKey)));
  key[0].len = sizeof(uint32_t) + (id % kBinPadNum);
  std::memcpy(&key[1], data.data(), key[0].len);
  return key;
}

/**
 * @param key A user-defined key.
 * @return The length of a given key including its header.
 */
auto
GetBinKeyLen(                        //
    const std::vector<BinKey>& key)  //
    -> size_t
{
  return sizeof(BinKey) + key[0].len;
}

/**
 * @brief Add a payload to a current payload.
 *
 * @param old_pay A current payload.
 * @param delta A payload to be added.
 * @param out_pay A buffer for a merged payload.
 * @return The length of the merged payload.
 */
auto
AddMerger(  //
    const uint64_t* old_pay,
    size_t /*old_len*/,
    const uint64_t* delta,
    size_t /*delta_len*/,
    uint64_t* out_pay)  //
    -> size_t
{
  *out_pay = *old_pay + *delta;
  return sizeof(uint64_t);
}

/**
 * @brief Add a delta to a current payload.
 *
 * @param old_pay A current payload.
 * @param delta A delta to be added.
 * @param out_pay A buffer for a merged payload.
 * @return The length of the merged payload.
 */
auto
AddDeltaMerger(  //
    const uint64_t* old_pay,
    size_t /*old_len*/,
    const uint32_t* delta,
    size_t /*delta_len*/,
    uint64_t* out_pay)  //
    -> size_t
{
  *out_pay = *old_pay + *delta;
  return sizeof(uint64_t);
}

/**
 * @brief Append a delta to a current variable-length payload.
 *
 * @tparam T A class of deltas.
 * @param old_pay A current payload.
 * @param old_len The length of the current payload.
 * @param delta A delta to be appended.
 * @param delta_len The length of the delta.
 * @param out_pay A buffer for a merged payload.
 * @return The length of the merged payload.
 */
template <class T>
auto
AppendMerger(  //
    const std::byte* old_pay,
    const size_t old_len,
    const T* delta,
    const size_t delta_len,
    std::byte* out_pay)  //
    -> size_t
{
  std::memcpy(out_pay, old_pay, old_len);
  std::memcpy(out_pay + old_len, delta, delta_len);
  return old_len + delta_len;
}

/**
 * @param len The length of a payload.
 * @param seed A seed value for payload contents.
 * @return A payload with a given length.
 */
auto
MakeVarPayload(  //
    const size_t len,
    const size_t seed)  //
    -> std::vector<std::byte>
{
  std::vector<std::byte> payload(len);
  for (size_t i = 0; i < len; ++i) {
    payload[i] = static_cast<std::byte>(seed + i);
  }
  return payload;
}

/**
 * @param id The identifier of a key.
 * @return A variable-length key with a terminator.
 */
auto
MakeVarKey(           //
    const size_t id)  //
    -> std::string
{
  constexpr size_t kDigitNum = 8;
  const auto& num = std::to_string(id);
  return "key-" + std::string(kDigitNum - num.size(), '0') + num;
}

/**
 * @param index A target index.
 * @param key A target key.
 * @return The payload of a given key if it exists.
 */
template <class T>
auto
ReadFix(  //
    T& index,
    const uint64_t key)  //
    -> std::optional<uint64_t>
{
  typename T::PayloadBuf buf{};
  if (!index.Read(key, kLen, &buf)) return std::nullopt;
  return buf.Get();
}

/**
 * @param index A target index.
 * @param key A target key.
 * @return The payload of a given key if it exists.
 */
template <class T>
auto
ReadVar(  //
    T& index,
    const uint64_t key)  //
    -> std::optional<std::vector<std::byte>>
{
  typename T::PayloadBuf buf{};
  if (!index.Read(key, kLen, &buf)) return std::nullopt;
  const auto payload = std::span{buf.data}.first(buf.len);
  return std::vector<std::byte>(payload.begin(), payload.end());
}

/**
 * @param offset An offset added to keys and payloads.
 * @return An index with `kRecNum` records whose keys are `[offset, offset +
 * kRecNum)` and payloads are equal to their keys.
 */
auto
MakeIndex(                      //
    const uint64_t offset = 0)  //
    -> std::unique_ptr<Index>
{
  auto index = std::make_unique<Index>();
  for (uint64_t key = offset; key < offset + kRecNum; ++key) {
    index->Write(key, kLen, key, kLen);
  }
  return index;
}

/**
 * @param page_size The page size for each node.
 * @return A mapping table with its own garbage collector.
 */
auto
MakeMappingTable(                        //
    const size_t page_size = kPageSize)  //
    -> std::shared_ptr<MappingTable>
{
  return std::make_shared<MappingTable>(page_size, std::make_shared<GC>(1));
}

/**
 * @param n The number of entries.
 * @return Sorted entries whose payloads are equal to their keys.
 */
auto
MakeEntries(         //
    const size_t n)  //
    -> std::vector<Entry>
{
  std::vector<Entry> entries{};
  entries.reserve(n);
  for (uint64_t key = 0; key < n; ++key) {
    entries.emplace_back(key, key);
  }
  return entries;
}

/**
 * @brief Bulkload entries with all the given threads.
 *
 * @param index A target index.
 * @param entries All entries for bulkload.
 * @param thread_num The number of threads used for bulkload.
 */
template <class T>
void
BulkloadWithThreads(  //
    T& index,
    const std::vector<Entry>& entries,
    const size_t thread_num)
{
  index.Bulkload(entries, thread_num, kDefaultLeafFillFactor, kDefaultInnerFillFactor,
                 kMinEntriesPerThread);
}

/**
 * @brief Read records with an iterator and check their keys and payloads.
 *
 * @tparam kIsForward A flag for indicating forward or backward order.
 * @param iter A target iterator.
 * @param begin The expected key of the first record.
 * @param num The number of records to be read (zero for reading all records).
 * @return The expected key of the next record.
 */
template <bool kIsForward>
auto
ReadRecords(  //
    Index::Iterator<kIsForward>& iter,
    uint64_t begin,
    const size_t num = 0)  //
    -> uint64_t
{
  for (size_t i = 0; iter && (num == 0 || i < num); ++i, ++iter) {
    const auto [key, payload] = *iter;
    EXPECT_EQ(key, begin);
    EXPECT_EQ(payload, begin);
    if constexpr (kIsForward) {
      ++begin;
    } else {
      --begin;
    }
  }
  return begin;
}

/**
 * @brief Check that an index has just the records given by `MakeEntries`.
 *
 * @param index A target index.
 * @param n The number of records.
 */
template <class T>
void
VerifyRecords(  //
    T& index,
    const size_t n)
{
  uint64_t expected = 0;
  for (auto iter = index.Scan(); iter; ++iter, ++expected) {
    const auto [key, payload] = *iter;
    ASSERT_EQ(key, expected);
    ASSERT_EQ(payload, expected);
  }
  EXPECT_EQ(expected, n);
}

/**
 * @brief Check that an index has no records and only a root node.
 *
 * @param index A target index.
 */
void
VerifyEmptiness(  //
    Index& index)
{
  EXPECT_EQ(index.MemoryUsageDetailed().size(), 1UL);
  EXPECT_FALSE(ReadFix(index, 0));
}

/**
 * @param index A target index.
 * @return The sum of the memory usage of each level.
 */
template <class T>
auto
SumLevelUsage(       //
    const T& index)  //
    -> std::pair<size_t, size_t>
{
  size_t sum_used = 0;
  size_t sum_alloc = 0;
  for (const auto& [used, allocated] : index.MemoryUsageDetailed()) {
    sum_used += used;
    sum_alloc += allocated;
  }
  return {sum_used, sum_alloc};
}

/*############################################################################*
 * Test definitions: construction
 *############################################################################*/

TEST(BwTreeBuilderTest, BuiltIndexesWithAllParametersStoreRecords)
{
  auto index = Index::Builder{}
                   .SetPageSize(kPageSize)
                   .SetGCInterval(1)
                   .SetGCThreadNum(2)
                   .SetReuseCapacity(1024)
                   .SetDeltaRecordThreshold(2)
                   .SetMinNodeSize(kMinNodeSize)
                   .SetMaxMergedSize(kMaxMergedSize)
                   .SetHelpingWaitTime(0)
                   .Build();
  ASSERT_TRUE(index);

  // insert and delete records to invoke splitting and merging nodes
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_TRUE(index->Insert(key, kLen, key, kLen));
  }
  for (uint64_t key = 0; key < kRecNum; key += 2) {
    EXPECT_TRUE(index->Delete(key, kLen));
  }
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_EQ(ReadFix(*index, key).has_value(), key % 2 == 1);
  }
}

TEST(BwTreeBuilderTest, BuiltFixLenIndexesStoreRecords)
{
  auto index = FixLenIndex::Builder{}
                   .SetPageSize(kPageSize)
                   .SetGCInterval(1)
                   .SetReuseCapacity(0)  // do not reuse pages
                   .Build();
  static_assert(std::is_same_v<decltype(index), std::unique_ptr<FixLenIndex>>);
  ASSERT_TRUE(index);
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_FALSE(index->Insert(key, key));
  }
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_EQ(index->Read(key), key);
  }

  // a built index can share a mapping table
  auto table = MakeMappingTable();
  auto shared = FixLenIndex::Builder{}.SetMappingTable(table).Build();
  EXPECT_EQ(table.use_count(), 2);
  EXPECT_FALSE(shared->Insert(0, 1));
  EXPECT_EQ(shared->Read(0), 1UL);
}

TEST(BwTreeBuilderTest, BuiltIndexesShareGivenMappingTable)
{
  auto table = MakeMappingTable();
  std::unique_ptr<Index> index_a{};
  std::unique_ptr<Index> index_b{};
  {
    // the page size is given by the mapping table
    auto builder = Index::Builder{}.SetPageSize(kSmallPageSize).SetMappingTable(table);
    index_a = builder.Build();
    index_b = builder.Build();
  }
  EXPECT_EQ(table.use_count(), 3);
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_TRUE(index_a->Insert(key, kLen, key, kLen));
    EXPECT_TRUE(index_b->Insert(key, kLen, ~key, kLen));
  }

  // the mapping table outlives an index sharing it
  index_a.reset();
  EXPECT_EQ(table.use_count(), 2);
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_EQ(ReadFix(*index_b, key), ~key);
    EXPECT_TRUE(index_b->Delete(key, kLen));
  }

  // a new index can reuse the mapping table
  index_a = Index::Builder{}.SetMappingTable(table).Build();
  BulkloadWithThreads(*index_a, MakeEntries(kRecNum), kBulkThreadNum);
  VerifyRecords(*index_a, kRecNum);
}

TEST(BwTreeBuilderTest, IndexesWithDifferentKeysShareMappingTable)
{
  auto table = MakeMappingTable(kDefaultPageSize);  // for long variable-length keys
  Index fix_index{table};
  VarKeyIndex var_index{table};
  EXPECT_EQ(table.use_count(), 3);
  for (uint64_t id = 0; id < kRecNum; ++id) {
    auto key = MakeVarKey(id);
    EXPECT_TRUE(fix_index.Insert(id, kLen, id, kLen));
    EXPECT_TRUE(var_index.Insert(key.data(), key.size() + 1, id, kLen));
  }
  VarKeyIndex::PayloadBuf buf{};
  for (uint64_t id = 0; id < kRecNum; ++id) {
    auto key = MakeVarKey(id);
    EXPECT_EQ(ReadFix(fix_index, id), id);
    ASSERT_TRUE(var_index.Read(key.data(), key.size() + 1, &buf));
    EXPECT_EQ(buf.Get(), id);
  }
}

TEST(BwTreeBuilderTest, NullMappingTableThrowsException)
{
  EXPECT_THROW(std::ignore = std::make_unique<Index>(std::shared_ptr<MappingTable>{}),
               std::invalid_argument);
}

TEST(BwTreeBuilderTest, InvalidPageSizesThrowExceptions)
{
  for (const size_t page_size : {256UL, 1000UL, 4097UL, 128UL * 1024UL}) {
    EXPECT_THROW(std::ignore = Index::Builder{}.SetPageSize(page_size).Build(),
                 std::invalid_argument)
        << "page size: " << page_size;
  }

  // the maximum record size must be at most a third of a page
  EXPECT_THROW(std::ignore = LargePayIndex::Builder{}.SetPageSize(kSmallPageSize).Build(),
               std::invalid_argument);
  EXPECT_NO_THROW(std::ignore = LargePayIndex::Builder{}.SetPageSize(kPageSize).Build());
}

TEST(BwTreeBuilderTest, InvalidNodeSizesThrowExceptions)
{
  EXPECT_THROW(
      std::ignore = Index::Builder{}.SetPageSize(kPageSize).SetMaxMergedSize(kPageSize + 1).Build(),
      std::invalid_argument);
  EXPECT_THROW(std::ignore = Index::Builder{}  //
                                 .SetPageSize(kPageSize)
                                 .SetMinNodeSize(kMaxMergedSize + 1)
                                 .SetMaxMergedSize(kMaxMergedSize)
                                 .Build(),
               std::invalid_argument);
  EXPECT_NO_THROW(std::ignore = Index::Builder{}  //
                                    .SetPageSize(kPageSize)
                                    .SetMinNodeSize(kPageSize)
                                    .SetMaxMergedSize(kPageSize)
                                    .Build());
}

TEST(BwTreeBuilderTest, InvalidDeltaRecordThresholdsThrowExceptions)
{
  for (const size_t threshold : {0UL, kMaxDeltaRecordNum + 1}) {
    EXPECT_THROW(std::ignore = Index::Builder{}.SetDeltaRecordThreshold(threshold).Build(),
                 std::invalid_argument)
        << "threshold: " << threshold;
  }

  // the boundary values are accepted
  for (const size_t threshold : {1UL, kMaxDeltaRecordNum}) {
    auto index = Index::Builder{}.SetPageSize(kPageSize).SetDeltaRecordThreshold(threshold).Build();
    for (uint64_t key = 0; key < kRecNum; ++key) {
      EXPECT_TRUE(index->Insert(key, kLen, key, kLen));
    }
    VerifyRecords(*index, kRecNum);
  }
}

/*############################################################################*
 * Test definitions: key and payload lengths
 *############################################################################*/

TEST(BwTreeLengthTest, InvalidFixedLengthsThrowExceptions)
{
  Index index{};
  constexpr uint64_t kKey = 1;
  constexpr size_t kShortLen = sizeof(uint32_t);
  EXPECT_THROW(index.Write(kKey, kShortLen, kKey, kLen), std::invalid_argument);
  EXPECT_THROW(index.Write(kKey, kLen, kKey, kShortLen), std::invalid_argument);
  EXPECT_THROW(std::ignore = index.Insert(kKey, kShortLen, kKey, kLen), std::invalid_argument);
  EXPECT_THROW(std::ignore = index.Update(kKey, kLen, kKey, kShortLen), std::invalid_argument);
  EXPECT_THROW(std::ignore = index.Read(kKey, kShortLen, nullptr), std::invalid_argument);
  EXPECT_THROW(std::ignore = index.Delete(kKey, kShortLen), std::invalid_argument);
  EXPECT_THROW(std::ignore = index.Scan(std::make_tuple(kKey, kShortLen, true)),
               std::invalid_argument);
  EXPECT_THROW(
      std::ignore = index.ScanBackward(std::nullopt, std::make_tuple(kKey, kShortLen, true)),
      std::invalid_argument);
  EXPECT_FALSE(ReadFix(index, kKey));  // nothing has been written
}

TEST(BwTreeLengthTest, InvalidVariableLengthKeysThrowExceptions)
{
  VarKeyIndex index{};
  std::string key(kMaxVarKeySize + 1, 'a');
  EXPECT_THROW(index.Write(key.data(), 0, 1UL, kLen), std::invalid_argument);
  EXPECT_THROW(index.Write(key.data(), kMaxVarKeySize + 1, 1UL, kLen), std::invalid_argument);

  // the longest key is accepted
  key.resize(kMaxVarKeySize - 1);  // keep space for the terminator
  EXPECT_TRUE(index.Insert(key.data(), kMaxVarKeySize, 1UL, kLen));
  EXPECT_TRUE(index.Read(key.data(), kMaxVarKeySize, nullptr));
}

TEST(BwTreeLengthTest, InvalidVariableLengthPayloadsThrowExceptions)
{
  VarPayIndex index{};
  constexpr uint64_t kKey = 1;
  auto payload = MakeVarPayload(kMaxVarPaySize + 1, 0);
  EXPECT_THROW(index.Write(kKey, kLen, payload.data(), kMaxVarPaySize + 1), std::invalid_argument);

  // the longest and empty payloads are accepted
  EXPECT_TRUE(index.Insert(kKey, kLen, payload.data(), kMaxVarPaySize));
  payload.resize(kMaxVarPaySize);
  EXPECT_EQ(ReadVar(index, kKey), payload);
  EXPECT_TRUE(index.Update(kKey, kLen, payload.data(), 0));
  EXPECT_EQ(ReadVar(index, kKey), std::vector<std::byte>{});
}

TEST(BwTreeLengthTest, SplitsKeepSpaceForLongestHighKeys)
{
  constexpr size_t kStride = 37;
  constexpr size_t kMaxLen = kMaxVarKeySize - 1;  // keep space for terminators

  // use keys of various lengths or only long keys
  for (const size_t range : {kMaxLen - std::to_string(kRecNum).size(), kMaxLen / 4}) {
    // the first digits determine the order of keys, and the others are padding
    std::vector<std::string> sorted{};
    sorted.reserve(kRecNum);
    for (size_t i = 0; i < kRecNum; ++i) {
      sorted.emplace_back(std::to_string(kRecNum + i)).resize(kMaxLen - (i * kStride % range), 'a');
    }

    for (const bool ascending : {true, false}) {
      // NOTE: inner nodes of 1 KiB have only two of the longest keys, and so
      // inserting only long keys in descending order keeps increasing heights
      if (!ascending && range < kMaxLen / 2) continue;

      VarKeyIndex index{kPageSize};
      for (size_t i = 0; i < kRecNum; ++i) {
        const auto pos = ascending ? i : kRecNum - 1 - i;
        auto& key = sorted[pos];
        ASSERT_TRUE(index.Insert(key.data(), key.size() + 1, pos, kLen));
      }

      size_t pos = 0;
      for (auto&& iter = index.Scan(); iter; ++iter, ++pos) {
        ASSERT_LT(pos, kRecNum);
        ASSERT_STREQ(iter.GetKey(), sorted[pos].data());
        ASSERT_EQ(iter.GetPayload(), pos);
      }
      EXPECT_EQ(pos, kRecNum);
      for (auto& key : sorted) {
        ASSERT_TRUE(index.Read(key.data(), key.size() + 1, nullptr));
      }
    }
  }
}

/*############################################################################*
 * Test definitions: user-defined variable-length keys
 *############################################################################*/

/**
 * @brief A fixture for testing user-defined keys with each comparator.
 *
 * @tparam Comp A comparator class.
 */
template <class Comp>
class BwTreeUserDefinedKeyTest : public ::testing::Test
{
};

using BinComps = ::testing::Types<BinComp, InPlaceBinComp>;
TYPED_TEST_SUITE(BwTreeUserDefinedKeyTest, BinComps);

TYPED_TEST(BwTreeUserDefinedKeyTest, RecordsAreSortedByGivenComparators)
{
  using BinIndex = BwTree<BinKey*, uint64_t, TypeParam>;
  constexpr uint32_t kStride = 7;  // coprime to the number of records
  constexpr uint32_t kBegin = kRecNum / 4;
  constexpr uint32_t kEnd = kRecNum / 2;
  const auto is_live = [](const uint64_t id) { return id < kBegin || id % 8 == 0; };

  BinIndex index{};
  typename BinIndex::PayloadBuf buf{};
  InPlaceBinComp::call_num_ = 0;

  // write records in non-sequential order and delete most of them
  for (uint32_t i = 0; i < kRecNum; ++i) {
    const auto id = static_cast<uint32_t>((size_t{i} * kStride) % kRecNum);
    auto key = MakeBinKey(id);
    ASSERT_FALSE(index.Read(key.data(), GetBinKeyLen(key), &buf));
    ASSERT_TRUE(index.Insert(key.data(), GetBinKeyLen(key), id, kLen));
  }
  for (uint32_t id = 0; id < kRecNum; ++id) {
    if (is_live(id)) continue;
    auto key = MakeBinKey(id);
    ASSERT_TRUE(index.Delete(key.data(), GetBinKeyLen(key)));
  }
  for (uint32_t id = 0; id < kRecNum; ++id) {
    auto key = MakeBinKey(id);
    ASSERT_EQ(index.Read(key.data(), GetBinKeyLen(key), &buf), is_live(id));
    if (is_live(id)) {
      ASSERT_EQ(buf.Get(), id);
    }
  }

  // scan a part of records in both directions
  std::vector<uint64_t> expected{};
  for (uint64_t id = kBegin / 2; id <= kEnd; ++id) {
    if (is_live(id)) {
      expected.emplace_back(id);
    }
  }
  auto begin = MakeBinKey(kBegin / 2);
  auto end = MakeBinKey(kEnd);
  const auto begin_key = std::make_tuple(begin.data(), GetBinKeyLen(begin), kClosed);
  const auto end_key = std::make_tuple(end.data(), GetBinKeyLen(end), kClosed);
  std::vector<uint64_t> actual{};
  for (auto iter = index.Scan(begin_key, end_key); iter; ++iter) {
    actual.emplace_back(iter.GetPayload());
  }
  EXPECT_EQ(actual, expected);
  actual.clear();
  for (auto iter = index.ScanBackward(begin_key, end_key); iter; ++iter) {
    actual.emplace_back(iter.GetPayload());
  }
  std::reverse(actual.begin(), actual.end());
  EXPECT_EQ(actual, expected);

  // keys are compared in place only if possible
  constexpr auto kInPlace = InPlaceComparable<TypeParam, BinKey*>;
  EXPECT_EQ(InPlaceBinComp::call_num_ > 0, kInPlace);
}

/*############################################################################*
 * Test definitions: user-defined fixed-length keys
 *############################################################################*/

/**
 * @brief A fixture for testing fixed-length keys with each size.
 *
 * @tparam Key A key class.
 */
template <class Key>
class BwTreeFixedKeyTest : public ::testing::Test
{
};

using FixedKeys = ::testing::Types<  //
    FixedKey<16>,                    // small nodes are searched linearly
    FixedKey<64>,                    // small nodes are searched linearly
    FixedKey<128>                    // every node is searched with binary search
    >;
TYPED_TEST_SUITE(BwTreeFixedKeyTest, FixedKeys);

TYPED_TEST(BwTreeFixedKeyTest, RecordsAreSortedByInPlaceComparators)
{
  using Comp = InPlaceFixedComp<TypeParam>;
  using FixedIndex = BwTree<TypeParam, uint64_t, Comp>;
  constexpr uint32_t kStride = 7;  // coprime to the number of records
  const auto make_key = [](const uint32_t id) {
    TypeParam key{};
    for (size_t i = 0; i < sizeof(id); ++i) {  // big endian
      key.data[sizeof(TypeParam) - 1 - i] = static_cast<uint8_t>(id >> (8U * i));
    }
    return key;
  };

  FixedIndex index{kPageSize};
  typename FixedIndex::PayloadBuf buf{};
  Comp::call_num_ = 0;

  // write records in non-sequential order and delete a half of them
  for (uint32_t i = 0; i < kRecNum; ++i) {
    const auto id = static_cast<uint32_t>((size_t{i} * kStride) % kRecNum);
    ASSERT_TRUE(index.Insert(make_key(id), sizeof(TypeParam), id, kLen));
  }
  for (uint32_t id = 1; id < kRecNum; id += 2) {
    ASSERT_TRUE(index.Delete(make_key(id), sizeof(TypeParam)));
  }
  for (uint32_t id = 0; id < kRecNum; ++id) {
    ASSERT_EQ(index.Read(make_key(id), sizeof(TypeParam), &buf), id % 2 == 0);
    if (id % 2 == 0) {
      ASSERT_EQ(buf.Get(), id);
    }
  }

  uint64_t expected = 0;
  for (auto iter = index.Scan(); iter; ++iter, expected += 2) {
    ASSERT_EQ(iter.GetPayload(), expected);
  }
  EXPECT_GE(expected, kRecNum);
  EXPECT_GT(Comp::call_num_, 0UL);
}

/*############################################################################*
 * Test definitions: memory usage
 *############################################################################*/

TEST(BwTreeMemoryUsageTest, EmptyIndexUsesOnlyRootNode)
{
  const Index index{};
  const auto& detailed = index.MemoryUsageDetailed();
  ASSERT_EQ(detailed.size(), 1UL);
  const auto [used, allocated] = detailed.front();
  EXPECT_GT(used, 0UL);
  EXPECT_EQ(allocated, kDefaultPageSize);

  // a standalone index also counts its mapping table
  const auto [total_used, total_alloc] = index.MemoryUsage();
  EXPECT_GT(total_used, used);
  EXPECT_GT(total_alloc, allocated);
}

TEST(BwTreeMemoryUsageTest, MemoryUsageIsSumOfEachLevel)
{
  auto table = MakeMappingTable();
  Index shared{table};
  Index standalone{kPageSize};
  for (uint64_t key = 0; key < kRecNum; ++key) {
    shared.Write(key, kLen, key, kLen);
    standalone.Write(key, kLen, key, kLen);
  }

  const auto& detailed = shared.MemoryUsageDetailed();
  EXPECT_GT(detailed.size(), 1UL);
  for (const auto& [used, allocated] : detailed) {
    EXPECT_GT(used, 0UL);
    EXPECT_LE(used, allocated);
  }
  EXPECT_EQ(shared.MemoryUsage(), SumLevelUsage(shared));

  // a standalone index additionally counts its mapping table
  const auto [sum_used, sum_alloc] = SumLevelUsage(standalone);
  const auto [used, allocated] = standalone.MemoryUsage();
  EXPECT_GT(used, sum_used);
  EXPECT_GT(allocated, sum_alloc);
}

/*############################################################################*
 * Test definitions: record merging
 *############################################################################*/

TEST(BwTreeMergerTest, WritesWithMergersMergePayloads)
{
  Index index{};
  constexpr uint64_t kKey = 1;
  constexpr uint64_t kInitVal = 10;
  constexpr uint64_t kAddVal = 5;

  // a merger is not used for inserting a new record
  index.Write(kKey, kLen, kInitVal, kLen, &AddMerger);
  EXPECT_EQ(ReadFix(index, kKey), kInitVal);

  index.Write(kKey, kLen, kAddVal, kLen, &AddMerger);
  EXPECT_EQ(ReadFix(index, kKey), kInitVal + kAddVal);
}

TEST(BwTreeMergerTest, UpsertWithMergersReturnsPreviousPayloads)
{
  Index index{};
  constexpr uint64_t kKey = 1;
  constexpr uint64_t kInitVal = 10;
  constexpr uint64_t kAddVal = 5;
  Index::PayloadBuf old{};
  EXPECT_FALSE(index.Upsert(kKey, kLen, kInitVal, kLen, &old, &AddMerger));
  EXPECT_TRUE(index.Upsert(kKey, kLen, kAddVal, kLen, &old, &AddMerger));
  EXPECT_EQ(old.Get(), kInitVal);
  EXPECT_EQ(ReadFix(index, kKey), kInitVal + kAddVal);
}

TEST(BwTreeMergerTest, UpdatesWithMergersMergeOnlyExistingPayloads)
{
  Index index{};
  constexpr uint64_t kKey = 1;
  constexpr uint64_t kInitVal = 10;
  constexpr uint64_t kAddVal = 5;
  EXPECT_FALSE(index.Update(kKey, kLen, kAddVal, kLen, nullptr, &AddMerger));
  EXPECT_FALSE(ReadFix(index, kKey));

  EXPECT_TRUE(index.Insert(kKey, kLen, kInitVal, kLen));
  Index::PayloadBuf old{};
  EXPECT_TRUE(index.Update(kKey, kLen, kAddVal, kLen, &old, &AddMerger));
  EXPECT_EQ(old.Get(), kInitVal);
  EXPECT_EQ(ReadFix(index, kKey), kInitVal + kAddVal);
}

TEST(BwTreeMergerTest, MergersAreAppliedToAllRecords)
{
  constexpr size_t kRoundNum = 3;
  Index index{};
  for (uint64_t key = 0; key < kRecNum; ++key) {
    index.Write(key, kLen, key, kLen, &AddMerger);
  }
  for (size_t i = 0; i < kRoundNum; ++i) {
    for (uint64_t key = 0; key < kRecNum; ++key) {
      index.Write(key, kLen, key, kLen, &AddMerger);
    }
  }
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_EQ(ReadFix(index, key), key * (kRoundNum + 1));
  }
}

TEST(BwTreeMergerTest, MergersCanExtendVariableLengthPayloads)
{
  constexpr size_t kRoundNum = 3;
  static_assert(kVarPayLen * (kRoundNum + 1) <= kMaxVarPaySize);

  // extending payloads invokes splitting nodes during consolidation
  VarPayIndex index{};
  for (uint64_t key = 0; key < kRecNum; ++key) {
    auto payload = MakeVarPayload(kVarPayLen, key);
    EXPECT_TRUE(index.Insert(key, kLen, payload.data(), payload.size()));
  }
  const auto used = index.MemoryUsage().first;
  for (size_t i = 1; i <= kRoundNum; ++i) {
    for (uint64_t key = 0; key < kRecNum; ++key) {
      auto delta = MakeVarPayload(kVarPayLen, key + i);
      EXPECT_TRUE(
          index.Update(key, kLen, delta.data(), delta.size(), nullptr, &AppendMerger<std::byte>));
    }
  }
  EXPECT_GT(index.MemoryUsage().first, used);

  for (uint64_t key = 0; key < kRecNum; ++key) {
    std::vector<std::byte> expected{};
    for (size_t i = 0; i <= kRoundNum; ++i) {
      const auto& part = MakeVarPayload(kVarPayLen, key + i);
      expected.insert(expected.end(), part.begin(), part.end());
    }
    EXPECT_EQ(ReadVar(index, key), expected);
  }
}

/*############################################################################*
 * Test definitions: delta updates
 *############################################################################*/

TEST(BwTreeDeltaTest, DeltasAreMergedIntoFixedLengthPayloads)
{
  DeltaIndex index{};
  constexpr uint64_t kKey = 1;
  constexpr uint64_t kInitVal = 10;
  constexpr uint32_t kDelta = 5;
  constexpr size_t kDeltaLen = sizeof(uint32_t);

  // a delta cannot create a new record
  EXPECT_FALSE(
      index.template Update<uint32_t>(kKey, kLen, kDelta, kDeltaLen, nullptr, &AddDeltaMerger));
  EXPECT_FALSE(ReadFix(index, kKey));

  EXPECT_TRUE(index.Insert(kKey, kLen, kInitVal, kLen));
  DeltaIndex::PayloadBuf old{};
  EXPECT_TRUE(
      index.template Update<uint32_t>(kKey, kLen, kDelta, kDeltaLen, &old, &AddDeltaMerger));
  EXPECT_EQ(old.Get(), kInitVal);
  EXPECT_EQ(ReadFix(index, kKey), kInitVal + kDelta);
}

TEST(BwTreeDeltaTest, DeltasMustHaveTheLengthOfDeltaType)
{
  DeltaIndex index{};
  constexpr uint64_t kKey = 1;
  constexpr uint32_t kDelta = 5;
  EXPECT_TRUE(index.Insert(kKey, kLen, kKey, kLen));
  EXPECT_THROW(std::ignore = index.template Update<uint32_t>(kKey, kLen, kDelta, kLen, nullptr,
                                                             &AddDeltaMerger),
               std::invalid_argument);
  EXPECT_EQ(ReadFix(index, kKey), kKey);
}

TEST(BwTreeDeltaTest, DeltasAreMergedIntoVariableLengthPayloads)
{
  VarDeltaIndex index{};
  constexpr uint64_t kKey = 1;
  constexpr uint32_t kDelta = 0x03040506;
  auto base = MakeVarPayload(kVarPayLen, 0);
  EXPECT_TRUE(index.Insert(kKey, kLen, base.data(), base.size()));
  EXPECT_TRUE(index.template Update<uint32_t>(kKey, kLen, kDelta, sizeof(uint32_t), nullptr,
                                              &AppendMerger<uint32_t>));

  auto expected = base;
  expected.resize(base.size() + sizeof(uint32_t));
  std::memcpy(&expected[base.size()], &kDelta, sizeof(uint32_t));
  EXPECT_EQ(ReadVar(index, kKey), expected);
}

/*############################################################################*
 * Test definitions: fixed-length wrappers
 *############################################################################*/

TEST(BwTreeFixLenTest, WriteAPIsReturnPreviousPayloads)
{
  FixLenIndex index{};
  constexpr uint64_t kKey = 1;
  EXPECT_FALSE(index.Update(kKey, 10UL));
  EXPECT_FALSE(index.Delete(kKey));
  EXPECT_FALSE(index.Insert(kKey, 10UL));
  EXPECT_EQ(index.Insert(kKey, 20UL), 10UL);  // the existing payload is returned
  EXPECT_EQ(index.Read(kKey), 10UL);
  EXPECT_EQ(index.Upsert(kKey, 20UL), 10UL);
  EXPECT_EQ(index.Update(kKey, 30UL), 20UL);
  EXPECT_EQ(index.Delete(kKey), 30UL);
  EXPECT_FALSE(index.Read(kKey));
  EXPECT_FALSE(index.Upsert(kKey, 40UL));
  index.Write(kKey, 50UL);
  EXPECT_EQ(index.Read(kKey), 50UL);
}

TEST(BwTreeFixLenTest, MergersAndDeltasAreAccepted)
{
  FixLenDeltaIndex index{};
  constexpr uint64_t kKey = 1;
  constexpr uint64_t kInitVal = 10;
  constexpr uint64_t kAddVal = 5;
  constexpr uint32_t kDelta = 3;
  index.Write(kKey, kInitVal, kLen, &AddMerger);
  EXPECT_EQ(index.Upsert(kKey, kAddVal, kLen, &AddMerger), kInitVal);
  EXPECT_EQ(index.Update(kKey, kAddVal, kLen, &AddMerger), kInitVal + kAddVal);
  EXPECT_EQ(index.template Update<uint32_t>(kKey, kDelta, kLen, &AddDeltaMerger),
            kInitVal + 2 * kAddVal);
  EXPECT_EQ(index.Read(kKey), kInitVal + 2 * kAddVal + kDelta);
}

TEST(BwTreeFixLenTest, ScansAndBulkloadAreForwarded)
{
  FixLenIndex index{};
  index.Bulkload(MakeEntries(kRecNum), kBulkThreadNum);

  constexpr uint64_t kBegin = kRecNum / 4;
  constexpr uint64_t kEnd = kRecNum / 2;
  uint64_t expected = kBegin;
  for (auto iter = index.Scan(std::make_tuple(kBegin, kLen, true),  //
                              std::make_tuple(kEnd, kLen, false));
       iter; ++iter, ++expected) {
    ASSERT_EQ(iter.GetKey(), expected);
  }
  EXPECT_EQ(expected, kEnd);

  expected = kEnd;
  for (auto iter = index.ScanBackward(std::make_tuple(kBegin, kLen, false),  //
                                      std::make_tuple(kEnd, kLen, true));
       iter; ++iter, --expected) {
    ASSERT_EQ(iter.GetKey(), expected);
  }
  EXPECT_EQ(expected, kBegin);
  EXPECT_EQ(index.MemoryUsage(), index.GetIndex().MemoryUsage());
}

TEST(BwTreeFixLenTest, ConstructorArgumentsAreForwarded)
{
  auto table = MakeMappingTable();
  {
    FixLenIndex index{table};
    EXPECT_EQ(table.use_count(), 2);
    for (uint64_t key = 0; key < kRecNum; ++key) {
      EXPECT_FALSE(index.Insert(key, key));
    }
    EXPECT_EQ(index.MemoryUsage(), SumLevelUsage(index.GetIndex()));
  }
  EXPECT_EQ(table.use_count(), 1);

  FixLenIndex index{kPageSize, 1};
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_FALSE(index.Insert(key, key));
  }
  for (uint64_t key = 0; key < kRecNum; ++key) {
    EXPECT_EQ(index.Read(key), key);
  }
  EXPECT_THROW(std::ignore = std::make_unique<FixLenIndex>(kSmallPageSize - 1),
               std::invalid_argument);
}

/*############################################################################*
 * Test definitions: iterators
 *############################################################################*/

TEST(BwTreeIteratorTest, IteratorsCanBeDestructedBeforeEnd)
{
  auto index = MakeIndex();
  for (const size_t num : {0UL, 1UL, kHalfNum}) {
    {
      auto iter = index->Scan();
      if (num > 0) {
        EXPECT_EQ(ReadRecords(iter, 0, num), num);
      }
      EXPECT_TRUE(iter);
    }
    {
      auto iter = index->ScanBackward();
      if (num > 0) {
        EXPECT_EQ(ReadRecords(iter, kRecNum - 1, num), kRecNum - 1 - num);
      }
      EXPECT_TRUE(iter);
    }
  }

  // the released guards do not prevent the following scans
  auto iter = index->Scan();
  EXPECT_EQ(ReadRecords(iter, 0), kRecNum);
  EXPECT_FALSE(iter);
}

TEST(BwTreeIteratorTest, ScansWithoutRecordsReturnEmptyIterators)
{
  Index index{};
  EXPECT_FALSE(index.Scan());
  EXPECT_FALSE(index.ScanBackward());

  index.Write(0UL, kLen, 0UL, kLen);
  constexpr uint64_t kKey = 1;
  EXPECT_FALSE(index.Scan(std::make_tuple(kKey, kLen, true)));
  EXPECT_FALSE(index.ScanBackward(std::nullopt, std::make_tuple(0UL, kLen, false)));
}

TEST(BwTreeIteratorTest, MoveConstructedIteratorsContinueScans)
{
  auto index = MakeIndex();
  {
    auto iter = index->Scan();
    const auto next = ReadRecords(iter, 0, kHalfNum);
    auto moved = std::move(iter);
    EXPECT_FALSE(iter);  // NOLINT(bugprone-use-after-move)
    EXPECT_EQ(ReadRecords(moved, next), kRecNum);
  }
  {
    auto iter = index->ScanBackward();
    const auto next = ReadRecords(iter, kRecNum - 1, kHalfNum);
    auto moved = std::move(iter);
    EXPECT_FALSE(iter);  // NOLINT(bugprone-use-after-move)
    EXPECT_EQ(ReadRecords(moved, next), ~0UL);
  }
}

TEST(BwTreeIteratorTest, MoveAssignedIteratorsReleaseTheirGuards)
{
  // use another index because a thread cannot hold the guards of the same GC
  auto index_a = MakeIndex();
  auto index_b = MakeIndex(kRecNum);
  {
    auto iter_a = index_a->Scan();
    ReadRecords(iter_a, 0, kHalfNum);
    auto iter_b = index_b->Scan();
    const auto next = ReadRecords(iter_b, kRecNum, kHalfNum);
    iter_a = std::move(iter_b);
    EXPECT_FALSE(iter_b);  // NOLINT(bugprone-use-after-move)
    EXPECT_EQ(ReadRecords(iter_a, next), 2 * kRecNum);
  }
  {
    auto iter_a = index_a->ScanBackward();
    ReadRecords(iter_a, kRecNum - 1, kHalfNum);
    auto iter_b = index_b->ScanBackward();
    const auto next = ReadRecords(iter_b, 2 * kRecNum - 1, kHalfNum);
    iter_a = std::move(iter_b);
    EXPECT_FALSE(iter_b);  // NOLINT(bugprone-use-after-move)
    EXPECT_EQ(ReadRecords(iter_a, next), kRecNum - 1);
  }

  // the guards of the moved iterators have been released
  auto iter_a = index_a->Scan();
  EXPECT_EQ(ReadRecords(iter_a, 0), kRecNum);
  auto iter_b = index_b->Scan();
  EXPECT_EQ(ReadRecords(iter_b, kRecNum), 2 * kRecNum);
}

TEST(BwTreeIteratorTest, IteratorsCanBeMoveAssignedToEmptyOnes)
{
  auto index = MakeIndex();
  {
    Index::Iterator<kForward> iter{};
    EXPECT_FALSE(iter);
    iter = index->Scan();
    EXPECT_EQ(ReadRecords(iter, 0), kRecNum);
  }
  {
    Index::Iterator<kBackward> iter{};
    EXPECT_FALSE(iter);
    iter = index->ScanBackward();
    EXPECT_EQ(ReadRecords(iter, kRecNum - 1), ~0UL);
  }
}

TEST(BwTreeIteratorTest, SelfMoveAssignmentKeepsPositions)
{
  auto index = MakeIndex();
  auto iter = index->Scan();
  const auto next = ReadRecords(iter, 0, kHalfNum);
  auto& alias = iter;  // avoid warnings for self-moving
  iter = std::move(alias);
  EXPECT_EQ(ReadRecords(iter, next), kRecNum);
}

TEST(BwTreeIteratorTest, IteratorsReturnLengthsOfFixedLengthData)
{
  auto index = MakeIndex();
  auto iter = index->Scan();
  ASSERT_TRUE(iter);
  EXPECT_EQ(iter.GetKeyLength(), kLen);
  EXPECT_EQ(iter.GetPayloadLength(), kLen);
}

TEST(BwTreeIteratorTest, IteratorsReturnVariableLengthData)
{
  constexpr size_t kNum = 1000;
  constexpr size_t kMaxLen = kMaxVarPaySize < 64 ? kMaxVarPaySize : 64;

  VarIndex index{kLargePageSize};
  std::vector<std::byte> payload(kMaxLen);
  for (size_t id = 0; id < kNum; ++id) {
    auto key = MakeVarKey(id);
    const auto pay_len = id % (kMaxLen + 1);
    std::memset(payload.data(), static_cast<int>(id), pay_len);
    ASSERT_TRUE(index.Insert(key.data(), key.size() + 1, payload.data(), pay_len));
  }

  size_t id = 0;
  for (auto iter = index.Scan(); iter; ++iter, ++id) {
    const auto& key = MakeVarKey(id);
    const auto pay_len = id % (kMaxLen + 1);
    ASSERT_EQ(iter.GetKeyLength(), key.size() + 1);
    ASSERT_STREQ(iter.GetKey(), key.c_str());
    ASSERT_EQ(iter.GetPayloadLength(), pay_len);
    const auto* pay = iter.GetPayload();
    const std::vector<std::byte> expected(pay_len, static_cast<std::byte>(id));
    ASSERT_TRUE(std::ranges::equal(std::span{pay, pay_len}, expected));
    const auto [key_ptr, pay_ptr] = *iter;
    EXPECT_EQ(key_ptr, iter.GetKey());
    EXPECT_EQ(pay_ptr, pay);
  }
  EXPECT_EQ(id, kNum);
}

TEST(BwTreeIteratorTest, IteratorsRetainCopiedEndKeys)
{
  constexpr size_t kBegin = 10;
  constexpr size_t kMiddle = kRecNum / 2;
  constexpr size_t kEnd = kRecNum - 10;

  VarIndex index{kLargePageSize};
  std::vector<std::byte> payload(kLen);
  for (size_t id = 0; id < kRecNum; ++id) {
    auto key = MakeVarKey(id);
    ASSERT_TRUE(index.Insert(key.data(), key.size() + 1, payload.data(), kLen));
  }

  // iterators must not refer to the given keys after their construction
  const auto release_key = [](std::unique_ptr<std::string>& key) {
    std::ranges::fill(*key, '\0');
    key.reset();
  };

  {
    auto begin_key = std::make_unique<std::string>(MakeVarKey(kBegin));
    auto end_key = std::make_unique<std::string>(MakeVarKey(kEnd));
    auto iter = index.Scan(std::make_tuple(begin_key->data(), begin_key->size() + 1, true),
                           std::make_tuple(end_key->data(), end_key->size() + 1, true));
    release_key(begin_key);
    release_key(end_key);

    size_t id = kBegin;
    for (; iter && id != kMiddle; ++iter, ++id) {
      ASSERT_STREQ(iter.GetKey(), MakeVarKey(id).c_str());
    }
    auto constructed = std::move(iter);
    decltype(constructed) assigned{};
    assigned = std::move(constructed);
    for (; assigned; ++assigned, ++id) {
      ASSERT_STREQ(assigned.GetKey(), MakeVarKey(id).c_str());
    }
    EXPECT_EQ(id, kEnd + 1);
  }
  {
    auto begin_key = std::make_unique<std::string>(MakeVarKey(kBegin));
    auto end_key = std::make_unique<std::string>(MakeVarKey(kEnd));
    auto iter = index.ScanBackward(std::make_tuple(begin_key->data(), begin_key->size() + 1, true),
                                   std::make_tuple(end_key->data(), end_key->size() + 1, true));
    release_key(begin_key);
    release_key(end_key);

    size_t id = kEnd;
    for (; iter && id != kMiddle; ++iter, --id) {
      ASSERT_STREQ(iter.GetKey(), MakeVarKey(id).c_str());
    }
    auto constructed = std::move(iter);
    decltype(constructed) assigned{};
    assigned = std::move(constructed);
    for (; assigned; ++assigned, --id) {
      ASSERT_STREQ(assigned.GetKey(), MakeVarKey(id).c_str());
    }
    EXPECT_EQ(id, kBegin - 1);
  }
}

/*############################################################################*
 * Test definitions: bulkload
 *############################################################################*/

TEST(BwTreeBulkloadTest, EntriesCanBeBulkloadedWithMultipleThreads)
{
  for (const size_t thread_num : {1UL, 2UL, kBulkThreadNum}) {
    Index index{};
    BulkloadWithThreads(index, MakeEntries(kRecNum), thread_num);
    VerifyRecords(index, kRecNum);
  }
}

TEST(BwTreeBulkloadTest, ThreadsAreLimitedByEntriesPerThread)
{
  // the default number of entries for each thread limits the threads to one
  static_assert(kRecNum < bulkload::kDefaultEntriesPerThread);
  Index index{};
  index.Bulkload(MakeEntries(kRecNum), kBulkThreadNum);
  VerifyRecords(index, kRecNum);

  // two threads are used for the entries more than the limit
  constexpr size_t kEntriesPerThread = (kRecNum / 2) + 1;
  Index limited{};
  limited.Bulkload(MakeEntries(kRecNum), kBulkThreadNum, kDefaultLeafFillFactor,
                   kDefaultInnerFillFactor, kEntriesPerThread);
  VerifyRecords(limited, kRecNum);
}

TEST(BwTreeBulkloadTest, ZeroEntriesPerThreadThrowsException)
{
  Index index{};
  EXPECT_THROW(index.Bulkload(MakeEntries(kRecNum), kBulkThreadNum, kDefaultLeafFillFactor,
                              kDefaultInnerFillFactor, 0),
               std::invalid_argument);
  VerifyEmptiness(index);
}

TEST(BwTreeBulkloadTest, PartialTreesWithDifferentHeightsAreMerged)
{
  // compute the number of entries for a partial tree with only leaf nodes,
  // which stops before its next level has more than two inner nodes
  using NodeHeader = component::NodeHeader<uint64_t, std::less<>>;
  constexpr auto kCapacity = NodeHeader::GetBulkCapacity(kSmallPageSize);
  constexpr auto kRecPerLeaf =
      static_cast<size_t>(static_cast<double>(kCapacity) * kDefaultLeafFillFactor) / kFixRecLen;
  constexpr auto kRecPerInner =  // an inner record has a key, a page ID, and metadata
      static_cast<size_t>(static_cast<double>(kCapacity) * kDefaultInnerFillFactor) / kFixRecLen;
  constexpr size_t kMaxLeafNum = 2 * kRecPerInner;
  constexpr size_t kLowRecNum = kMaxLeafNum * kRecPerLeaf;

  // the second partition has one more leaf, which requires an inner level
  constexpr size_t kThreadNum = 2;
  constexpr size_t kTotalNum = kThreadNum * kLowRecNum + 1;
  Index index{kSmallPageSize};
  BulkloadWithThreads(index, MakeEntries(kTotalNum), kThreadNum);
  VerifyRecords(index, kTotalNum);

  // the lower partial tree has been raised to the height of the other one
  const auto& detailed = index.MemoryUsageDetailed();
  ASSERT_EQ(detailed.size(), 3UL);
  EXPECT_EQ(detailed.back().second, kSmallPageSize);  // only a root node

  // the bulkloaded tree can be modified
  for (uint64_t key = 0; key < kTotalNum; key += 2) {
    EXPECT_TRUE(index.Delete(key, kLen));
  }
  for (uint64_t key = kTotalNum; key < 2 * kTotalNum; ++key) {
    EXPECT_TRUE(index.Insert(key, kLen, key, kLen));
  }
  for (uint64_t key = 0; key < 2 * kTotalNum; ++key) {
    EXPECT_EQ(ReadFix(index, key).has_value(), key >= kTotalNum || key % 2 == 1);
  }
}

TEST(BwTreeBulkloadTest, FillFactorsChangeNodeNum)
{
  constexpr double kLowFill = 0.5;
  Index dense{};
  dense.Bulkload(MakeEntries(kRecNum));
  Index sparse{};
  sparse.Bulkload(MakeEntries(kRecNum), 1, kLowFill, kLowFill);
  VerifyRecords(sparse, kRecNum);
  EXPECT_GT(SumLevelUsage(sparse).second, SumLevelUsage(dense).second);
}

TEST(BwTreeBulkloadTest, InvalidFillFactorsThrowExceptions)
{
  const auto& entries = MakeEntries(kRecNum);
  constexpr double kTooSmall = 0.05;  // nodes would be merged immediately
  for (const double fill : {0.0, -0.5, 1.5, kTooSmall, std::numeric_limits<double>::quiet_NaN()}) {
    Index index{};
    EXPECT_THROW(index.Bulkload(entries, 1, fill), std::invalid_argument) << "fill: " << fill;
    EXPECT_THROW(index.Bulkload(entries, 1, kDefaultLeafFillFactor, fill), std::invalid_argument)
        << "fill: " << fill;
    VerifyEmptiness(index);
  }
}

TEST(BwTreeBulkloadTest, BulkloadingIntoNonEmptyIndexThrowsException)
{
  const auto& entries = MakeEntries(kRecNum);
  Index index{};
  constexpr uint64_t kKey = kRecNum;
  EXPECT_TRUE(index.Insert(kKey, kLen, kKey, kLen));
  EXPECT_THROW(index.Bulkload(entries), std::logic_error);
  EXPECT_EQ(ReadFix(index, kKey), kKey);

  // empty entries are ignored without verification
  EXPECT_NO_THROW(index.Bulkload(std::vector<Entry>{}));
}

TEST(BwTreeBulkloadTest, UnsortedEntriesThrowExceptionAndKeepIndexEmpty)
{
  auto entries = MakeEntries(kRecNum);
  std::swap(entries[kRecNum - 2], entries[kRecNum - 1]);  // after constructing many nodes
  for (const size_t thread_num : {1UL, kBulkThreadNum}) {
    Index index{};
    EXPECT_THROW(BulkloadWithThreads(index, entries, thread_num), std::invalid_argument);
    VerifyEmptiness(index);

    // the index remains available for bulkloading
    BulkloadWithThreads(index, MakeEntries(kRecNum), thread_num);
    VerifyRecords(index, kRecNum);
  }
}

TEST(BwTreeBulkloadTest, DuplicateKeysAtPartitionBoundaryThrowException)
{
  constexpr size_t kPartSize = kRecNum / kBulkThreadNum;
  auto entries = MakeEntries(kRecNum);
  std::get<0>(entries[kPartSize]) = std::get<0>(entries[kPartSize - 1]);
  Index index{};
  EXPECT_THROW(BulkloadWithThreads(index, entries, kBulkThreadNum), std::invalid_argument);
  VerifyEmptiness(index);

  BulkloadWithThreads(index, MakeEntries(kRecNum), kBulkThreadNum);
  VerifyRecords(index, kRecNum);
}

}  // namespace bw_tree::test
}  // namespace dbgroup::index
