/*
 * Copyright 2021 Database Group, Nagoya University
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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_COMMON_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_COMMON_HPP_

// C++ standard libraries
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <type_traits>

// our libraries
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/memory/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component
{
/*######################################################################################
 * Internal enum and classes
 *####################################################################################*/

/// Alias for representing logical page IDs.
using PageID = uint64_t;

/**
 * @brief Internal return codes for representing results of delta-chain traversal.
 *
 */
enum DeltaRC {
  kReachBaseNode = 0,
  kRecordFound,
  kRecordNotFound,
  kNodeRemoved,
  kKeyIsInSibling,
  kAbortMerge,
};

/**
 * @brief A flag for distinguishing leaf/internal nodes.
 *
 */
enum NodeType : uint16_t {
  kLeaf = 0,
  kInner,
};

/**
 * @brief A flag for representing the types of delta records.
 *
 */
enum DeltaType : uint16_t {
  kNotDelta = 0,
  kInsert,
  kModify,
  kDelete,
  kRemoveNode,
  kMerge,
};

/**
 * @brief IDs of thread-local buffers for loading variable-length keys.
 *
 * Each ID has its own buffer, and so keys loaded with different IDs do not overwrite
 * each other.
 */
enum KeyBufID : size_t {
  kNodeLowKey = 0,
  kNodeHighKey,
  kNodeRecKey,
  kNodeCompKey,
  kDeltaRecKey,
  kDeltaCompKey,
};

/*######################################################################################
 * Internal constants
 *####################################################################################*/

/// bits for word alignments.
constexpr size_t kWordAlign = kWordSize - 1;

/// bits for cache line alignments.
constexpr size_t kCacheAlign = kCacheLineSize - 1;

/// the NULL value for uintptr_t
constexpr uintptr_t kNullPtr = 0;

/*######################################################################################
 * Internal utility classes
 *####################################################################################*/

/**
 * @brief A struct for representing GC delta pages.
 *
 * @tparam kReuse a flag for reusing pages (only for fixed-length keys/payloads).
 */
template <bool kReuse>
struct alignas(kCacheLineSize) DeltaPage : public ::dbgroup::memory::DefaultTarget {
  /// @brief Reuse pages only if delta records have the same layout.
  static constexpr bool kReusePages = kReuse;
};

/*######################################################################################
 * Internal utility functions
 *####################################################################################*/

/**
 * @brief Shift a memory address by byte offsets.
 *
 * @param addr an original address.
 * @param offset an offset to shift.
 * @return void* a shifted address.
 */
constexpr auto
ShiftAddr(  //
    const void* addr,
    const size_t offset)  //
    -> void*
{
  return static_cast<std::byte*>(const_cast<void*>(addr)) + offset;
}

/**
 * @brief Load a key from a given address.
 *
 * @tparam Key a target key class.
 * @tparam kBufID the ID of a thread-local buffer for variable-length keys.
 * @param addr the address of a target key.
 * @param key_len the length of a target key.
 * @return a loaded key.
 * @note For variable-length keys, the returned key refers to a thread-local buffer, so
 * it is valid until this function is called with the same buffer ID.
 */
template <class Key, KeyBufID kBufID>
auto
LoadKey(  //
    const void* addr,
    [[maybe_unused]] const size_t key_len)  //
    -> Key
{
  if constexpr (IsVarLenData<Key>()) {
    using KeyWOPtr = std::remove_pointer_t<Key>;
    thread_local const std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
        tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                ::dbgroup::memory::Release<KeyWOPtr>};

    memcpy(tls_key.get(), addr, key_len);
    return tls_key.get();
  } else {
    Key key{};
    memcpy(std::bit_cast<void*>(&key), addr, sizeof(Key));
    return key;
  }
}

/**
 * @brief Store a key into a given address.
 *
 * @tparam Key a target key class.
 * @param addr the destination address.
 * @param key a target key.
 * @param key_len the length of a target key.
 */
template <class Key>
void
StoreKey(  //
    void* addr,
    const Key& key,
    const size_t key_len)
{
  if constexpr (IsVarLenData<Key>()) {
    memcpy(addr, key, key_len);
  } else {
    memcpy(addr, std::bit_cast<const void*>(&key), key_len);
  }
}

/**
 * @brief Parse an entry of bulkload according to key's type.
 *
 * @tparam Entry std::pair or std::tuple for containing entries.
 * @param entry a bulkload entry.
 * @retval 1st: a target key.
 * @retval 2nd: a target payload.
 * @retval 3rd: the length of a target key.
 * @retval 4th: the length of a target payload.
 */
template <class Entry>
constexpr auto
ParseEntry(const Entry& entry)  //
    -> std::tuple<std::tuple_element_t<0, Entry>, std::tuple_element_t<1, Entry>, size_t, size_t>
{
  using Key = std::tuple_element_t<0, Entry>;
  using Payload = std::tuple_element_t<1, Entry>;

  constexpr auto kTupleSize = std::tuple_size_v<Entry>;
  static_assert(2 <= kTupleSize && kTupleSize <= 4);

  if constexpr (kTupleSize == 4) {
    return entry;
  } else if constexpr (kTupleSize == 3) {
    const auto& [key, payload, key_len] = entry;
    return {key, payload, key_len, sizeof(Payload)};
  } else {
    const auto& [key, payload] = entry;
    return {key, payload, sizeof(Key), sizeof(Payload)};
  }
}

/**
 * @brief Parse an entry of bulkload according to key's type.
 *
 * @tparam Entry std::pair or std::tuple for containing entries.
 * @param entry a bulkload entry.
 * @retval 1st: a target key.
 * @retval 2nd: the length of a target key.
 */
template <class Entry>
constexpr auto
ParseKey(const Entry& entry)  //
    -> std::pair<std::tuple_element_t<0, Entry>, size_t>
{
  using Key = std::tuple_element_t<0, Entry>;

  constexpr auto kTupleSize = std::tuple_size_v<Entry>;
  static_assert(2 <= kTupleSize && kTupleSize <= 4);

  if constexpr (kTupleSize == 4) {
    const auto& [key, payload, key_len, pay_len] = entry;
    return {key, key_len};
  } else if constexpr (kTupleSize == 3) {
    const auto& [key, payload, key_len] = entry;
    return {key, key_len};
  } else {
    const auto& [key, payload] = entry;
    return {key, sizeof(Key)};
  }
}

template <class T>
inline auto
DeepCopy(  //
    const T& obj,
    [[maybe_unused]] const size_t len)  //
    -> T
{
  if constexpr (IsVarLenData<T>()) {
    auto* ptr = ::dbgroup::memory::Allocate<std::remove_pointer_t<T>>(kMaxVarDataSize);
    memcpy(ptr, obj, len);
    return ptr;
  } else {
    return T{obj};
  }
}

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_COMMON_HPP_
