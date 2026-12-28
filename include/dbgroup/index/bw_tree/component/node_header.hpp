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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_

// C++ standard libraries
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A common base class of leaf/inner nodes in Bw-tree.
 *
 * Nodes use a slotted-page layout: record metadata grows from the top of a
 * page, and records grow from the bottom of a page. A highest key is stored at
 * the end of a page, and the first record (`meta_arr_[0]`) has a lowest key
 * unless this node is leftmost in its level.
 *
 * @tparam Key A target key class.
 * @tparam Comp A comparator class for keys.
 */
template <class Key, class Comp>
class NodeHeader : public PageHeader<Key, Comp>
{
 protected:
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Header = PageHeader<Key, Comp>;
  using Header::level_;
  using Header::live_num_;
  using Header::next_;
  using Header::rec_num_;
  using Header::usage_;

  template <class Entry>
  using BulkIter = typename std::vector<Entry>::const_iterator;

 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The size of headers in bytes.
  static constexpr size_t kHeaderSize = sizeof(Header) + 2 * sizeof(uint32_t);

  /// @brief The minimum number of records in bulkloaded nodes.
  static constexpr size_t kMinBulkRecNum = 2;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  NodeHeader(const NodeHeader&) = delete;
  NodeHeader(NodeHeader&&) = delete;

  auto operator=(const NodeHeader&) -> NodeHeader& = delete;
  auto operator=(NodeHeader&&) -> NodeHeader& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~NodeHeader() = default;

  /*##########################################################################*
   * Public getters/setters
   *##########################################################################*/

  /**
   * @retval true If this node is leftmost in its level.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  IsLeftmost() const noexcept  //
      -> bool
  {
    return leftmost_;
  }

  /**
   * @return The byte length to be added to a left sibling node by merging.
   */
  [[nodiscard]]
  constexpr auto
  GetNodeDiff() const noexcept  //
      -> size_t
  {
    const auto meta = meta_arr_[0];
    return !meta.deleted ? usage_ - meta.key_len  // only the highest will be removed
                         : usage_ - meta.key_len - (kMetaSize + meta.rec_len);
  }

  /**
   * @return The length of a lowest key (zero for leftmost nodes).
   */
  [[nodiscard]]
  constexpr auto
  GetLowKeyLen() const noexcept  //
      -> size_t
  {
    return leftmost_ ? 0 : meta_arr_[0].key_len;
  }

  /**
   * @brief Get the lowest key in this node.
   *
   * @return The lowest key.
   * @note This function does not check the existence of a lowest key.
   */
  [[nodiscard]]
  auto
  GetLowKey() const noexcept  //
      -> Key
  {
    const auto meta = meta_arr_[0];
    return LoadKey<Key, kNodeLowKey>(GetKeyAddr(meta), meta.key_len);
  }

  /**
   * @return The length of a highest key (zero for rightmost nodes).
   */
  [[nodiscard]]
  constexpr auto
  GetHighKeyLen() const noexcept  //
      -> size_t
  {
    return hk_len_;
  }

  /**
   * @return The highest key if it exists.
   */
  [[nodiscard]]
  auto
  GetHighKey() const noexcept  //
      -> std::optional<Key>
  {
    if (hk_len_ == 0) return std::nullopt;
    return LoadKey<Key, kNodeHighKey>(GetHighKeyAddr(), hk_len_);
  }

  /**
   * @brief Copy the highest key into a given buffer.
   *
   * @param out An output buffer that has sufficient capacity.
   * @return The length of the copied key (zero for rightmost nodes).
   */
  auto
  CopyHighKeyTo(                 //
      void* out) const noexcept  //
      -> size_t
  {
    std::memcpy(out, GetHighKeyAddr(), hk_len_);
    return hk_len_;
  }

  /**
   * @brief Copy the lowest key into a given buffer.
   *
   * @param out An output buffer that has sufficient capacity.
   * @return The length of the copied key.
   * @note This function does not check the existence of a lowest key.
   */
  auto
  CopyLowKeyTo(                  //
      void* out) const noexcept  //
      -> size_t
  {
    const auto meta = meta_arr_[0];
    std::memcpy(out, GetKeyAddr(meta), meta.key_len);
    return meta.key_len;
  }

  /**
   * @param pos The position of a target record.
   * @return A key in a target record.
   */
  [[nodiscard]]
  auto
  GetKey(                               //
      const size_t pos) const noexcept  //
      -> Key
  {
    return GetRecordKey(meta_arr_[pos]);
  }

  /**
   * @brief Set a sibling node.
   *
   * @param pid The page ID of the sibling node.
   */
  constexpr void
  SetNext(  //
      const PageID pid) noexcept
  {
    next_ = pid;
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Check whether a given key is beyond the key range of this node.
   *
   * @param key A target key to be compared.
   * @param key_len The length of the search key.
   * @param closed A flag for indicating closed/open intervals (false checks
   * keys just less than a given key).
   * @retval true If a given key is greater than or equal to (or greater than
   * for open intervals) the highest key.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  IsInSibling(  //
      const Key& key,
      const size_t key_len,
      const bool closed) const  //
      -> bool
  {
    if (hk_len_ == 0) return false;

    const auto* high_addr = GetHighKeyAddr();
    return closed ? !IsLessThan<Comp, kNodeCompKey>(key, key_len, high_addr, hk_len_)
                  : IsGreaterThan<Comp, kNodeCompKey>(key, key_len, high_addr, hk_len_);
  }

  /**
   * @brief Get the position of a specified key.
   *
   * If there is no specified key in this node, this returns the minimum
   * position that is greater than the specified key.
   *
   * @param key A target key.
   * @param key_len The length of the search key.
   * @return The pair of record's existence and the searched position.
   * @note This function assumes that the given key must be in the range of
   * this node. If the given key is greater than the highest key of this node,
   * this function will return incorrect results.
   */
  [[nodiscard]]
  auto
  SearchRecord(  //
      const Key& key,
      const size_t key_len) const  //
      -> std::pair<ReturnCode, size_t>
  {
    // the leftmost record in the leftmost inner node does not have a key
    const auto begin_pos = static_cast<size_t>(level_ > 0 && leftmost_);
    const auto [found, pos] = SearchPosition(key, key_len, begin_pos);
    // a logically deleted record only remains as a lowest key
    return {found && !meta_arr_[pos].deleted ? kRecordFound : kRecordNotFound, pos};
  }

  /*##########################################################################*
   * Public SMO utilities
   *##########################################################################*/

  /**
   * @brief Copy a highest key from a given node.
   *
   * This function must be called before copying records because a highest key
   * is stored at the end of a page.
   *
   * @param node An original node that has a highest key.
   */
  void
  CopyHighKeyFrom(  //
      const NodeHeader* node) noexcept
  {
    assert(offset_ == page_size_);

    next_ = node->next_;
    SetHighKey(node->GetHighKeyAddr(), node->hk_len_);
  }

  /**
   * @brief Reserve the space for a highest key that is determined after copying
   * records (i.e., a split-left node).
   *
   */
  constexpr void
  ReserveHighKey() noexcept
  {
    assert(offset_ == page_size_);

    offset_ = page_size_ - kMaxKeyLen;
  }

  /**
   * @brief Set the lowest key of a given node as a highest key in this node.
   *
   * @param r_node A split-right node.
   * @note A highest key region must be reserved by `ReserveHighKey`.
   */
  void
  CopyHighKeyFromLowKeyOf(  //
      const NodeHeader* r_node) noexcept
  {
    const auto meta = r_node->meta_arr_[0];
    hk_len_ = meta.key_len;
    std::memcpy(GetHighKeyAddr(), r_node->GetKeyAddr(meta), meta.key_len);
    usage_ += meta.key_len;
  }

  /**
   * @brief Copy the lowest record of a base node as the lowest key of a new
   * node.
   *
   * The lowest key of a non-leftmost node must remain even if it has been
   * logically deleted, so this function copies the record as is.
   *
   * @param node An empty target base node.
   * @param orig_node An original base node.
   */
  static void
  CopyLowestKeyFromBase(  //
      NodeHeader* node,
      const NodeHeader* orig_node) noexcept
  {
    const auto meta = orig_node->meta_arr_[0];
    CopyLowestKey(node, orig_node->GetKeyAddr(meta), meta);
  }

  /**
   * @brief Copy a delta record as the lowest key of a new node.
   *
   * The lowest key of a non-leftmost node must remain even if it has been
   * logically deleted, so a delete-delta record is copied as a logically
   * deleted record.
   *
   * @tparam DeltaT A class of delta records.
   * @param node An empty target base node.
   * @param rec An original delta record.
   */
  template <class DeltaT>
  static void
  CopyLowestKeyFromDelta(  //
      NodeHeader* node,
      const DeltaT* rec) noexcept
  {
    auto meta = rec->GetRecordMeta();
    if (rec->GetDeltaType() == kDelete) {
      constexpr bool kDeleted = true;
      meta = Metadata{kDeleted, 0, meta.key_len, meta.key_len};
    }
    CopyLowestKey(node, rec->GetRecordAddr(), meta);
  }

  /**
   * @brief Copy a live record from a base node.
   *
   * A logically deleted record is physically removed (i.e., not copied).
   *
   * @tparam NodeT A class of nodes.
   * @param node A target base node.
   * @param orig_node An original base node.
   * @param pos The position of a target record.
   * @param r_node A split-right node for switching.
   */
  template <class NodeT>
  static void
  CopyRecordFrom(  //
      NodeT*& node,
      const NodeHeader* orig_node,
      const size_t pos,
      NodeT*& r_node) noexcept
  {
    const auto meta = orig_node->meta_arr_[pos];
    if (meta.deleted) return;
    CopyRecord(node, orig_node->GetKeyAddr(meta), meta, r_node);
  }

  /**
   * @brief Copy a live record from a delta record.
   *
   * A delete-delta record is physically removed (i.e., not copied).
   *
   * @tparam NodeT A class of nodes.
   * @tparam DeltaT A class of delta records.
   * @param node A target base node.
   * @param rec An original delta record.
   * @param r_node A split-right node for switching.
   */
  template <class NodeT, class DeltaT>
  static void
  CopyRecordFrom(  //
      NodeT*& node,
      const DeltaT* rec,
      NodeT*& r_node) noexcept
  {
    if (rec->GetDeltaType() == kDelete) return;

    // the target record is insert/modify delta
    CopyRecord(node, rec->GetRecordAddr(), rec->GetRecordMeta(), r_node);
  }

  /*##########################################################################*
   * Public bulkload utilities
   *##########################################################################*/

  /**
   * @param page_size The page size for each node.
   * @return The capacity of a node for bulkloading records.
   * @note The capacity excludes the space for a header and a highest key.
   */
  [[nodiscard]]
  static constexpr auto
  GetBulkCapacity(                      //
      const size_t page_size) noexcept  //
      -> size_t
  {
    return page_size - kHeaderSize - kMaxKeyLen;
  }

  /**
   * @brief Create a node filled with records up to a given fill factor for
   * bulkloading.
   *
   * @tparam Entry A container of a key/payload pair.
   * @tparam Verifier A class of functions for verifying entries.
   * @param iter The begin position of target records.
   * @param iter_end The end position of target records.
   * @param fill_factor The ratio of records to the capacity of this node.
   * @param verify An optional function for verifying each entry before it is
   * stored in this node.
   * @note The capacity excludes the space for a header and a highest key. Each
   * node has at least `kMinBulkRecNum` records regardless of the fill factor so
   * that each upper level has fewer nodes than its lower level.
   */
  template <class Entry, class Verifier = std::nullptr_t>
  void
  Bulkload(  //
      BulkIter<Entry>& iter,
      const BulkIter<Entry>& iter_end,
      const double fill_factor,
      const Verifier& verify = nullptr)
  {
    ReserveHighKey();
    const auto max_usage = static_cast<size_t>(GetBulkCapacity(page_size_) * fill_factor);
    for (; iter < iter_end; ++iter) {
      if constexpr (!std::is_null_pointer_v<Verifier>) {
        verify(iter);
      }
      const auto [key, payload, key_len, pay_len] = ParseEntry(*iter);
      const auto rec_len = key_len + pay_len;
      if (rec_num_ >= kMinBulkRecNum && usage_ + kMetaSize + rec_len > max_usage) break;

      offset_ -= rec_len;
      StoreKey(ShiftAddr(this, offset_), key, key_len);
      std::memcpy(ShiftAddr(this, offset_ + key_len), GetSrcAddr(payload), pay_len);
      meta_arr_[rec_num_++] = Metadata{offset_, key_len, rec_len};
      ++live_num_;
      usage_ += kMetaSize + rec_len;
    }
  }

  /**
   * @brief Link this node with a right sibling node.
   *
   * @param r_pid The page ID of a right sibling node.
   * @param r_node A right sibling node that has its lowest key.
   * @note The space for a highest key must be reserved by `Bulkload`.
   */
  void
  LinkSiblingNode(  //
      const PageID r_pid,
      const NodeHeader* r_node) noexcept
  {
    next_ = r_pid;
    CopyHighKeyFromLowKeyOf(r_node);
  }

  /**
   * @brief Link border nodes between partial trees.
   *
   * @tparam MappingTable A class for representing mapping tables.
   * @param l_pid The page ID of a highest border node in a left tree.
   * @param r_pid The page ID of a lowest border node in a right tree.
   * @param m_table A mapping table to resolve page IDs.
   * @note The border nodes must be in the same level.
   */
  template <class MappingTable>
  static void
  LinkVerticalBorderNodes(  //
      PageID l_pid,
      PageID r_pid,
      const MappingTable& m_table) noexcept
  {
    while (true) {
      auto* l_node = m_table.template Load<NodeHeader>(l_pid);
      auto* r_node = m_table.template Load<NodeHeader>(r_pid);
      l_node->LinkSiblingNode(r_pid, r_node);
      r_node->leftmost_ = 0;
      if (l_node->level_ == 0) return;  // all the border nodes are linked

      // go down to the lower level
      l_pid = l_node->template GetPayload<PageID>(l_node->meta_arr_[l_node->rec_num_ - 1]);
      r_pid = r_node->template GetPayload<PageID>(r_node->meta_arr_[0]);
    }
  }

  /**
   * @brief Remove the lowest keys from the leftmost inner nodes.
   *
   * @tparam MappingTable A class for representing mapping tables.
   * @param pid The page ID of a root node.
   * @param m_table A mapping table to resolve page IDs.
   * @note The first record in the leftmost inner nodes does not have a key.
   */
  template <class MappingTable>
  static void
  RemoveLeftmostKeys(  //
      const PageID pid,
      const MappingTable& m_table) noexcept
  {
    for (auto* node = m_table.template Load<NodeHeader>(pid); node->level_ > 0;) {
      auto& meta = node->meta_arr_[0];
      const auto key_len = meta.key_len;
      meta = Metadata{meta.offset + key_len, 0, meta.rec_len - key_len};
      node->usage_ -= key_len;
      node = m_table.template Load<NodeHeader>(node->template GetPayload<PageID>(meta));
    }
  }

 protected:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The maximum length of keys.
  static constexpr size_t kMaxKeyLen = MaxSize<Key, kMaxVarKeySize>();

  /// @brief The length of record metadata.
  static constexpr size_t kMetaSize = sizeof(Metadata);

  /// @brief A comparator for keys.
  static constexpr Comp kLess{};

  /// @brief The maximum size of keys for linear search.
  static constexpr size_t kMaxLinearSearchKeySize = 64;

  /// @brief A flag for using linear search in nodes with a few small keys.
  static constexpr bool kUseLinearSearch =
      !IsVarLenData<Key>() && kMaxKeyLen <= kMaxLinearSearchKeySize;

  /// @brief The maximum number of records to be searched linearly (64 for keys
  /// of up to 8 bytes, and inversely proportional to the size of larger keys).
  static constexpr size_t kMaxLinearSearchNum = 512 / std::max<size_t>(kMaxKeyLen, kWordSize);

  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @brief Construct an empty node.
   *
   * @param page_size The page size of this node.
   * @param level The level where this node is.
   * @param leftmost A flag for indicating leftmost nodes.
   */
  constexpr NodeHeader(  //
      const size_t page_size,
      const size_t level,
      const bool leftmost) noexcept
      : Header{level, kNotDelta}
      , page_size_{static_cast<uint32_t>(page_size)}
      , offset_{static_cast<uint32_t>(page_size)}
      , leftmost_{static_cast<uint32_t>(leftmost)}
  {
    static_assert(sizeof(NodeHeader) == kHeaderSize);
  }

  /*##########################################################################*
   * Internal getters/setters
   *##########################################################################*/

  /**
   * @param meta Metadata of a corresponding record.
   * @return An address of a target key.
   */
  [[nodiscard]]
  constexpr auto
  GetKeyAddr(                              //
      const Metadata meta) const noexcept  //
      -> const void*
  {
    return ShiftAddr(this, meta.offset);
  }

  /**
   * @param meta Metadata of a corresponding record.
   * @return An address of a target payload.
   */
  [[nodiscard]]
  constexpr auto
  GetPayloadAddr(                          //
      const Metadata meta) const noexcept  //
      -> const void*
  {
    return ShiftAddr(this, meta.offset + meta.key_len);
  }

  /**
   * @return An address of a highest key.
   */
  [[nodiscard]]
  constexpr auto
  GetHighKeyAddr() noexcept  //
      -> void*
  {
    return ShiftAddr(this, page_size_ - hk_len_);
  }

  /**
   * @return An address of a highest key.
   */
  [[nodiscard]]
  constexpr auto
  GetHighKeyAddr() const noexcept  //
      -> const void*
  {
    return ShiftAddr(this, page_size_ - hk_len_);
  }

  /**
   * @param meta Metadata of a corresponding record.
   * @return A target key.
   * @note For variable-length keys, the returned key may refer to a
   * thread-local buffer (see `LoadKey`).
   */
  [[nodiscard]]
  auto
  GetRecordKey(                            //
      const Metadata meta) const noexcept  //
      -> Key
  {
    return LoadKey<Key, kNodeRecKey>(GetKeyAddr(meta), meta.key_len);
  }

  /**
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param meta Metadata of a target record.
   * @return The result of comparing the search key with the record key.
   * @see CompareKey
   */
  [[nodiscard]]
  auto
  CompareRecordKey(  //
      const Key& key,
      const size_t key_len,
      const Metadata meta) const  //
      -> int
  {
    return CompareKey<Comp, kNodeRecKey>(key, key_len, GetKeyAddr(meta), meta.key_len);
  }

  /**
   * @brief Get the position of a search key.
   *
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param begin_pos The begin position of the search space.
   * @retval 1st: true if a record has the search key (even if the record has
   * been deleted logically).
   * @retval 1st: false otherwise.
   * @retval 2nd: The position of a found record.
   * @note If no record has the search key, this returns the minimum position
   * greater than the search key.
   */
  [[nodiscard]]
  auto
  SearchPosition(  //
      const Key& key,
      const size_t key_len,
      const size_t begin_pos) const  //
      -> std::pair<bool, size_t>
  {
    if constexpr (kUseLinearSearch) {
      if (rec_num_ <= begin_pos + kMaxLinearSearchNum) {
        return SearchLinearly(key, key_len, begin_pos);
      }
    }
    return SearchBinary(key, key_len, begin_pos);
  }

  /**
   * @brief Get the position of a search key by checking records from the front.
   *
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param pos The begin position of the search space.
   * @return The same as `SearchPosition`.
   */
  [[nodiscard]]
  auto
  SearchLinearly(  //
      const Key& key,
      const size_t key_len,
      size_t pos) const  //
      -> std::pair<bool, size_t>
  {
    const size_t rec_num = rec_num_;
    for (; pos < rec_num; ++pos) {
      const auto meta = meta_arr_[pos];
      if constexpr (InPlaceComparable<Comp, Key>) {
        const auto cmp = CompareRecordKey(key, key_len, meta);
        if (cmp <= 0) return {cmp == 0, pos};
      } else {
        const auto index_key = GetRecordKey(meta);
        if (!kLess(index_key, key)) return {!kLess(key, index_key), pos};
      }
    }
    return {false, pos};
  }

  /**
   * @brief Get the position of a search key using binary search.
   *
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param first The begin position of the search space.
   * @return The same as `SearchPosition`.
   */
  [[nodiscard]]
  auto
  SearchBinary(  //
      const Key& key,
      const size_t key_len,
      const size_t first) const  //
      -> std::pair<bool, size_t>
  {
    auto begin_pos = static_cast<int64_t>(first);
    auto end_pos = static_cast<int64_t>(rec_num_) - 1;
    while (begin_pos <= end_pos) {
      const auto pos = static_cast<size_t>(begin_pos + end_pos) >> 1UL;
      const auto cmp = CompareRecordKey(key, key_len, meta_arr_[pos]);
      if (cmp < 0) {  // a target key is in a left side
        end_pos = static_cast<int64_t>(pos) - 1;
      } else if (cmp > 0) {  // a target key is in a right side
        begin_pos = static_cast<int64_t>(pos) + 1;
      } else {  // find an equivalent key
        return {true, pos};
      }
    }
    return {false, static_cast<size_t>(begin_pos)};
  }

  /**
   * @tparam T A class of a target payload.
   * @param meta Metadata of a corresponding record.
   * @return A target payload.
   */
  template <class T>
  [[nodiscard]]
  auto
  GetPayload(                              //
      const Metadata meta) const noexcept  //
      -> T
  {
    T payload;
    std::memcpy(static_cast<void*>(&payload), GetPayloadAddr(meta), sizeof(T));
    return payload;
  }

  /**
   * @brief Set a highest key at the end of this page.
   *
   * @param key_addr The address of a highest key.
   * @param key_len The length of a highest key.
   */
  void
  SetHighKey(  //
      const void* key_addr,
      const size_t key_len) noexcept
  {
    hk_len_ = key_len;
    offset_ = page_size_ - key_len;
    std::memcpy(GetHighKeyAddr(), key_addr, key_len);
    usage_ += key_len;
  }

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Add a record into the bottom of a record block.
   *
   * @tparam T A class of payloads.
   * @param key A target key (ignored if `key_len` is zero).
   * @param key_len The length of a target key.
   * @param payload A target payload.
   */
  template <class T>
  void
  AddRecord(  //
      const Key& key,
      const size_t key_len,
      const T& payload) noexcept
  {
    const auto rec_len = key_len + sizeof(T);
    offset_ -= rec_len;
    if (key_len > 0) {
      StoreKey(ShiftAddr(this, offset_), key, key_len);
    }
    std::memcpy(ShiftAddr(this, offset_ + key_len), static_cast<const void*>(&payload), sizeof(T));
    meta_arr_[rec_num_++] = Metadata{offset_, key_len, rec_len};
    ++live_num_;
    usage_ += kMetaSize + rec_len;
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Copy a record into an empty node as its lowest key.
   *
   * @param node An empty target base node.
   * @param src The address of a source record.
   * @param meta Metadata of a source record.
   */
  static void
  CopyLowestKey(  //
      NodeHeader* node,
      const void* src,
      const Metadata meta) noexcept
  {
    assert(node->rec_num_ == 0);
    NodeHeader* no_split = nullptr;
    CopyRecord(node, src, meta, no_split);
  }

  /**
   * @brief Copy a record into a given node.
   *
   * If a split-right node is given and the current node is more than half full
   * or cannot store the record without using the space reserved for a highest
   * key, this function switches to the split-right node before copying the
   * record.
   *
   * @tparam NodeT A class of nodes.
   * @param node A target base node.
   * @param src The address of a source record.
   * @param meta Metadata of a source record.
   * @param r_node A split-right node for switching.
   */
  template <class NodeT>
  static void
  CopyRecord(  //
      NodeT*& node,
      const void* src,
      const Metadata meta,
      NodeT*& r_node) noexcept
  {
    const auto rec_len = meta.rec_len;
    NodeHeader* dest = node;
    if (r_node
        && (dest->usage_ > (dest->page_size_ - kHeaderSize) / 2
            || kHeaderSize + kMetaSize * (dest->rec_num_ + 1) + rec_len > dest->offset_)) {
      // switch to the split-right node
      node = r_node;
      r_node = nullptr;
      dest = node;
    }

    // copy a record into the bottom of a record block
    dest->offset_ -= rec_len;
    std::memcpy(ShiftAddr(dest, dest->offset_), src, rec_len);
    dest->meta_arr_[dest->rec_num_++] =
        Metadata{static_cast<bool>(meta.deleted), dest->offset_, meta.key_len, rec_len};
    dest->live_num_ += static_cast<uint64_t>(!meta.deleted);
    dest->usage_ += kMetaSize + rec_len;
  }

 protected:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The page size of this node.
  uint32_t page_size_ : 17 {};

  /// @brief The length of a highest key (stored at the end of a page).
  uint32_t hk_len_ : 15 {};

  /// @brief The bottom offset of a record block.
  uint32_t offset_ : 17 {};

  /// @brief A flag for indicating the leftmost node in its level.
  uint32_t leftmost_ : 1 {};

  /// @brief A reserved region.
  uint32_t : 14;

  /// @brief An actual data block (it starts with record metadata).
  Metadata meta_arr_[0];
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_
