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
#include <type_traits>

// our libraries
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/memory/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component
{
/*############################################################################*
 * Internal types
 *############################################################################*/

/// Alias for representing logical page IDs.
using PageID = uint64_t;

/**
 * @brief Internal return codes for representing results of delta-chain traversal.
 *
 */
enum ReturnCode {
  kReachBaseNode = 0,
  kRecordFound,
  kRecordNotFound,
  kKeyIsInSibling,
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
  kReserveMerge,
  kAbortMerge,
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

/*############################################################################*
 * Internal constants
 *############################################################################*/

/// bits for cache line alignments.
constexpr size_t kCacheAlign = kCacheLineSize - 1;

/// the NULL value for uintptr_t
constexpr uintptr_t kNullPtr = 0;

/*############################################################################*
 * Internal utility classes
 *############################################################################*/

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

/*############################################################################*
 * Internal utility functions
 *############################################################################*/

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
    alignas(alignof(KeyWOPtr)) thread_local std::byte tls_key[kMaxVarDataSize];
    auto* buf = static_cast<void*>(&tls_key);
    std::memcpy(buf, addr, key_len);
    return static_cast<Key>(buf);
  } else {
    Key key;
    std::memcpy(std::bit_cast<void*>(&key), addr, sizeof(Key));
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
    std::memcpy(addr, key, key_len);
  } else {
    std::memcpy(addr, std::bit_cast<const void*>(&key), key_len);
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
    std::memcpy(ptr, obj, len);
    return ptr;
  } else {
    return T{obj};
  }
}

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_COMMON_HPP_
