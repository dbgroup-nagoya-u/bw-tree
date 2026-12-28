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
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/memory/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component
{
/*############################################################################*
 * Internal types
 *############################################################################*/

/// @brief Alias for representing logical page IDs.
using PageID = uint64_t;

/**
 * @brief Internal return codes for representing results of delta-chain
 * traversal.
 *
 */
enum ReturnCode {
  /// @brief The traversal reaches a base node.
  kReachBaseNode = 0,

  /// @brief The traversal reaches a merged base node (i.e., the right part of
  /// a logical node).
  kReachMergedNode,

  /// @brief A delta record has a target record (or index-entry).
  kRecordFound,

  /// @brief A target record has been deleted.
  kRecordNotFound,

  /// @brief A target key is not in this node (i.e., another node has it).
  kKeyIsInSibling,
};

/**
 * @brief A flag for representing the types of delta records.
 *
 */
enum DeltaType : uint16_t {
  /// @brief Not a delta record (i.e., a base node).
  kNotDelta = 0,

  /// @brief An insert delta (or an index-entry delta in inner nodes).
  kInsert,

  /// @brief A modify delta.
  kModify,

  /// @brief A delete delta (or an index-delete delta in inner nodes).
  kDelete,

  /// @brief A remove-node delta for a node merged into its left sibling.
  kRemoveNode,

  /// @brief A merge delta for a node that has merged its right sibling.
  kMerge,

  /// @brief A reserve-merge delta for a node that is merging its right sibling.
  kReserveMerge,

  /// @brief An abort-merge delta for cancelling a reserve-merge delta.
  kAbortMerge,
};

/**
 * @brief IDs of thread-local buffers for loading variable-length keys.
 *
 * Each ID has its own buffer, and so keys loaded with different IDs do not
 * overwrite each other.
 * @note These buffers are only used for keys whose alignments are greater
 * than one (see `LoadKey`).
 */
enum KeyBufID : size_t {
  /// @brief A buffer for the lowest keys of base nodes.
  kNodeLowKey = 0,

  /// @brief A buffer for the highest keys of base nodes.
  kNodeHighKey,

  /// @brief A buffer for the record keys of base nodes.
  kNodeRecKey,

  /// @brief A buffer for comparing keys in base nodes.
  kNodeCompKey,

  /// @brief A buffer for the record keys of delta records.
  kDeltaRecKey,

  /// @brief A buffer for comparing keys in delta records.
  kDeltaCompKey,
};

/*############################################################################*
 * Internal constants
 *############################################################################*/

/// @brief Bits for cache line alignments.
constexpr size_t kCacheAlign = kCacheLineSize - 1;

/// @brief The null value of `uintptr_t`.
constexpr uintptr_t kNullPtr = 0;

/// @brief An expected maximum height of a tree.
constexpr size_t kExpectedTreeHeight = 8;

/// @brief The maximum number of horizontal moves before traversing the tree
/// from the root again.
constexpr size_t kMaxSiblingMoves = 4;

/*############################################################################*
 * Internal utility classes
 *############################################################################*/

/**
 * @brief A struct for representing GC delta pages.
 *
 * @tparam kReuse A flag for reusing pages (only for fixed-length
 * keys/payloads).
 */
template <bool kReuse>
struct alignas(kCacheLineSize) DeltaPage : public ::dbgroup::memory::DefaultTarget {
  /// @brief Reuse pages only if delta records have the same layout.
  static constexpr bool kReusePages = kReuse;
};

/**
 * @brief A type function for adding a target class to garbage collectors.
 *
 * @tparam GC A class of garbage collectors (or their builders) with variadic
 * target classes (e.g., `EpochBasedGC<Targets...>`).
 * @tparam Target A target class to be added.
 */
template <class GC, class Target>
struct AddGCTarget;

/**
 * @brief A type function for adding a target class to garbage collectors.
 *
 * @tparam GCTemplate A class template of garbage collectors (or their builders).
 * @tparam Targets Target classes of garbage collectors.
 * @tparam Target A target class to be added.
 * @note This function does not add `Target` if `Targets` contains it.
 */
template <template <class...> class GCTemplate, class... Targets, class Target>
struct AddGCTarget<GCTemplate<Targets...>, Target> {
  /// @brief A class of garbage collectors (or their builders) containing `Target`.
  using type = std::conditional_t<(std::is_same_v<Targets, Target> || ...),
                                  GCTemplate<Targets...>,
                                  GCTemplate<Targets..., Target>>;
};

/**
 * @brief An alias for adding a target class to garbage collectors.
 *
 * @tparam GC A class of garbage collectors (or their builders) with variadic
 * target classes (e.g., `EpochBasedGC<Targets...>`).
 * @tparam Target A target class to be added.
 */
template <class GC, class Target>
using AddGCTarget_t = typename AddGCTarget<GC, Target>::type;

/*############################################################################*
 * Internal utility functions
 *############################################################################*/

/**
 * @brief Load a key from a given address.
 *
 * @tparam Key A target key class.
 * @tparam kBufID The ID of a thread-local buffer for variable-length keys.
 * @param addr The address of a target key.
 * @param key_len The length of a target key.
 * @return A loaded key.
 * @note For variable-length keys whose alignments are one, the returned key
 * refers to the given address in place, so it is valid while the page is
 * protected by GC. For the other variable-length keys, the returned key refers
 * to a thread-local buffer (keys in pages may be misaligned), so it is valid
 * until this function is called with the same buffer ID.
 */
template <class Key, KeyBufID kBufID>
auto
LoadKey(  //
    const void* addr,
    [[maybe_unused]] const size_t key_len) noexcept  //
    -> Key
{
  if constexpr (IsVarLenData<Key>()) {
    using KeyWOPtr = std::remove_pointer_t<Key>;
    if constexpr (alignof(KeyWOPtr) == 1) {
      // keys in pages are not modified after publication and are protected by
      // GC, so refer to them in place (comparators only read keys)
      return const_cast<Key>(static_cast<const KeyWOPtr*>(addr));
    } else {
      // keys in pages may be misaligned, so copy them into an aligned buffer
      alignas(alignof(KeyWOPtr)) thread_local std::byte tls_key[kMaxVarKeySize];
      auto* buf = static_cast<void*>(&tls_key);
      std::memcpy(buf, addr, key_len);
      return static_cast<Key>(buf);
    }
  } else {
    Key key;
    std::memcpy(static_cast<void*>(&key), addr, sizeof(Key));
    return key;
  }
}

/**
 * @brief Compare a search key with a serialized key.
 *
 * @tparam Comp A comparator class.
 * @tparam kBufID The ID of a thread-local buffer for variable-length keys.
 * @tparam Key A target key class.
 * @param key A search key.
 * @param key_len The length of the search key.
 * @param addr The address of a serialized key.
 * @param index_key_len The length of the serialized key.
 * @retval A negative value if the search key is less than the serialized key.
 * @retval Zero if the keys are equivalent.
 * @retval A positive value if the search key is greater than the serialized
 * key.
 * @note The serialized key is not copied if the comparator can compare it in
 * place.
 */
template <class Comp, KeyBufID kBufID, class Key>
[[nodiscard]]
auto
CompareKey(  //
    const Key& key,
    [[maybe_unused]] const size_t key_len,
    const void* addr,
    const size_t index_key_len)  //
    -> int
{
  constexpr Comp kLess{};
  if constexpr (InPlaceComparable<Comp, Key>) {
    return kLess.CompareInPlace(key, key_len, addr, index_key_len);
  } else {
    const auto index_key = LoadKey<Key, kBufID>(addr, index_key_len);
    if (kLess(key, index_key)) return -1;
    return static_cast<int>(kLess(index_key, key));
  }
}

/**
 * @brief Check whether a search key is less than a serialized key.
 *
 * @tparam Comp A comparator class.
 * @tparam kBufID The ID of a thread-local buffer for variable-length keys.
 * @tparam Key A target key class.
 * @param key A search key.
 * @param key_len The length of the search key.
 * @param addr The address of a serialized key.
 * @param index_key_len The length of the serialized key.
 * @retval true If the search key is less than the serialized key.
 * @retval false Otherwise.
 * @see CompareKey
 */
template <class Comp, KeyBufID kBufID, class Key>
[[nodiscard]]
auto
IsLessThan(  //
    const Key& key,
    [[maybe_unused]] const size_t key_len,
    const void* addr,
    const size_t index_key_len)  //
    -> bool
{
  constexpr Comp kLess{};
  if constexpr (InPlaceComparable<Comp, Key>) {
    return kLess.CompareInPlace(key, key_len, addr, index_key_len) < 0;
  } else {
    return kLess(key, LoadKey<Key, kBufID>(addr, index_key_len));
  }
}

/**
 * @brief Check whether a search key is greater than a serialized key.
 *
 * @tparam Comp A comparator class.
 * @tparam kBufID The ID of a thread-local buffer for variable-length keys.
 * @tparam Key A target key class.
 * @param key A search key.
 * @param key_len The length of the search key.
 * @param addr The address of a serialized key.
 * @param index_key_len The length of the serialized key.
 * @retval true If the search key is greater than the serialized key.
 * @retval false Otherwise.
 * @see CompareKey
 */
template <class Comp, KeyBufID kBufID, class Key>
[[nodiscard]]
auto
IsGreaterThan(  //
    const Key& key,
    [[maybe_unused]] const size_t key_len,
    const void* addr,
    const size_t index_key_len)  //
    -> bool
{
  constexpr Comp kLess{};
  if constexpr (InPlaceComparable<Comp, Key>) {
    return kLess.CompareInPlace(key, key_len, addr, index_key_len) > 0;
  } else {
    return kLess(LoadKey<Key, kBufID>(addr, index_key_len), key);
  }
}

/**
 * @brief Store a key into a given address.
 *
 * @tparam Key A target key class.
 * @param addr The destination address.
 * @param key A target key.
 * @param key_len The length of a target key.
 */
template <class Key>
void
StoreKey(  //
    void* addr,
    const Key& key,
    const size_t key_len) noexcept
{
  if constexpr (IsVarLenData<Key>()) {
    std::memcpy(addr, key, key_len);
  } else {
    std::memcpy(addr, static_cast<const void*>(&key), key_len);
  }
}

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_COMMON_HPP_
