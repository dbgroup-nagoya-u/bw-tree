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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_

// C++ standard libraries
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>

// our libraries
#include <dbgroup/memory/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"

namespace dbgroup::index::bw_tree::component
{
// forward declarations for friend classes
template <class Key, class Comp>
class NodeHeader;

template <class Key, class Comp>
class DeltaRecord;

/**
 * @brief A common header of pages (i.e., base nodes and delta records).
 *
 * Base nodes and delta records are stored in the same slots of a mapping table, so
 * they share this header to check their types and keys without knowing their
 * actual classes. Note that some fields have different meanings for base nodes and
 * delta records (see each field).
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparator class for keys.
 */
template <class Key, class Comp>
class PageHeader
{
 public:
  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  PageHeader(const PageHeader&) = delete;
  PageHeader(PageHeader&&) = delete;

  auto operator=(const PageHeader&) -> PageHeader& = delete;
  auto operator=(PageHeader&&) -> PageHeader& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~PageHeader() = default;

  /*####################################################################################
   * Public getters
   *##################################################################################*/

  /**
   * @retval true if this is a leaf node or a delta record in the leaf level.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  IsLeaf() const  //
      -> bool
  {
    return is_inner_ == kLeaf;
  }

  /**
   * @retval true if this has no lowest key (i.e., a leftmost node in its level).
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  IsLeftmost() const  //
      -> bool
  {
    return meta_.key_len == 0;
  }

  /**
   * @return the modification type of this page (`kNotDelta` for base nodes).
   */
  [[nodiscard]] constexpr auto
  GetDeltaType() const  //
      -> DeltaType
  {
    return static_cast<DeltaType>(delta_type_);
  }

  /**
   * @return the byte length of the logical node including delta records.
   */
  [[nodiscard]] constexpr auto
  GetNodeSize() const  //
      -> size_t
  {
    return node_size_;
  }

  /**
   * @return the number of records in a base node or delta records in a chain.
   */
  [[nodiscard]] constexpr auto
  GetRecordCount() const  //
      -> size_t
  {
    return rec_count_;
  }

  /**
   * @brief Get the next pointer of a delta record or the sibling of a base node.
   *
   * @tparam T an expected class to be loaded.
   * @return the address of the next page in a delta chain (delta records) or the
   * page ID of a right sibling node (base nodes).
   */
  template <class T = const PageHeader*>
  [[nodiscard]] constexpr auto
  GetNext() const  //
      -> T
  {
    return reinterpret_cast<T>(next_);
  }

  /**
   * @return a highest key if exist.
   */
  [[nodiscard]] auto
  GetHighKey() const  //
      -> std::optional<Key>
  {
    const auto key_len = high_meta_.key_len;
    if (key_len == 0) return std::nullopt;

    Key key;
    if constexpr (IsVarLenData<Key>()) {
      thread_local const std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                  ::dbgroup::memory::Release<KeyWOPtr>};

      key = tls_key.get();
      memcpy(key, GetKeyAddr(high_meta_), key_len);
    } else {
      memcpy(std::bit_cast<void*>(&key), GetKeyAddr(high_meta_), sizeof(Key));
    }
    return key;
  }

  /*####################################################################################
   * Public utilities for comparing keys
   *##################################################################################*/

  /**
   * @param key a target key to be compared.
   * @retval true if the lowest key (or the key of a delta record) is the same as a
   * given one.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  HasSameKey(const Key& key) const  //
      -> bool
  {
    const auto& rec_key = GetKey(meta_);
    return !Comp{}(key, rec_key) && !Comp{}(rec_key, key);
  }

  /**
   * @param key a target key to be compared.
   * @param closed a flag for including the same key.
   * @retval true if the lowest key (or the key of a delta record) is less than or
   * equal to a given key.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  LowKeyIsLE(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    const auto& low_key = GetKey(meta_);
    return Comp{}(low_key, key) || (closed && !Comp{}(key, low_key));
  }

  /**
   * @param key a target key to be compared.
   * @param closed a flag for including the same key.
   * @retval true if the highest key is greater than a given key.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  HighKeyIsGE(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    const auto& high_key = GetHighKey();
    return !high_key || Comp{}(key, *high_key) || (closed && !Comp{}(*high_key, key));
  }

 protected:
  /*####################################################################################
   * Internal types
   *##################################################################################*/

  using KeyWOPtr = std::remove_pointer_t<Key>;

  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  /// the length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /// the length of record metadata.
  static constexpr size_t kMetaLen = sizeof(Metadata);

  /*####################################################################################
   * Internal constructors
   *##################################################################################*/

  /**
   * @brief Construct a new header.
   *
   * @param is_inner a flag for indicating the inner level.
   * @param delta_type the type of this page.
   * @param node_size the byte length of a logical node.
   * @param meta metadata of a lowest key or a record in a delta record.
   * @param high_meta metadata of a highest key.
   */
  constexpr PageHeader(  //
      const bool is_inner,
      const DeltaType delta_type,
      const size_t node_size = 0,
      const Metadata meta = Metadata{},
      const Metadata high_meta = Metadata{})
      : is_inner_{static_cast<uint16_t>(is_inner)}
      , delta_type_{static_cast<uint16_t>(delta_type)}
      , node_size_{static_cast<uint32_t>(node_size)}
      , meta_{meta}
      , high_meta_{high_meta}
  {
  }

  /*####################################################################################
   * Internal getters
   *##################################################################################*/

  /**
   * @param meta metadata of a corresponding record.
   * @return an address of a target key.
   */
  [[nodiscard]] constexpr auto
  GetKeyAddr(const Metadata meta) const  //
      -> void*
  {
    return ShiftAddr(this, meta.offset);
  }

  /**
   * @param meta metadata of a corresponding record.
   * @return an address of a target payload.
   */
  [[nodiscard]] constexpr auto
  GetPayloadAddr(const Metadata meta) const  //
      -> void*
  {
    return ShiftAddr(this, meta.offset + meta.key_len);
  }

  /**
   * @param meta metadata of a corresponding record.
   * @return a target key.
   * @note For variable-length keys, the returned key refers to a thread-local buffer.
   */
  [[nodiscard]] auto
  GetKey(const Metadata meta) const  //
      -> Key
  {
    Key key;
    if constexpr (IsVarLenData<Key>()) {
      thread_local const std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                  ::dbgroup::memory::Release<KeyWOPtr>};

      key = tls_key.get();
      memcpy(key, GetKeyAddr(meta), meta.key_len);
    } else {
      memcpy(std::bit_cast<void*>(&key), GetKeyAddr(meta), sizeof(Key));
    }
    return key;
  }

  /**
   * @tparam T a class of a target payload.
   * @param meta metadata of a corresponding record.
   * @return a target payload.
   */
  template <class T>
  [[nodiscard]] auto
  GetPayload(const Metadata meta) const  //
      -> T
  {
    T payload{};
    memcpy(std::bit_cast<void*>(&payload), GetPayloadAddr(meta), sizeof(T));
    return payload;
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// a flag for indicating whether this page is in the leaf or inner level.
  uint16_t is_inner_ : 1;

  /// a flag for indicating the types of delta records (`kNotDelta` for base nodes).
  uint16_t delta_type_ : 3;

  /// a blank block for alignment.
  uint16_t : 0;

  /// the number of records in a base node or delta records in a chain.
  uint16_t rec_count_{0};

  /// the byte length of the logical node including delta records.
  uint32_t node_size_{0};

  /// the next page in a delta chain (delta records) or the page ID of a right sibling
  /// node (base nodes).
  uintptr_t next_{kNullPtr};

  /// metadata of a lowest key (base nodes) or an embedded record (delta records).
  Metadata meta_;

  /// metadata of a highest key.
  Metadata high_meta_;

 private:
  /*####################################################################################
   * Friend classes
   *##################################################################################*/

  // derived classes access the protected members of other pages via this class
  friend class NodeHeader<Key, Comp>;
  friend class DeltaRecord<Key, Comp>;
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_
