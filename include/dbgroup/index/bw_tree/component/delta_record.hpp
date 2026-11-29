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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_

// C++ standard libraries
#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

// our libraries
#include <dbgroup/constants.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing delta records in Bw-tree.
 *
 * Note that this class fills a page from top to bottom (key => payload =>
 * highest key), and each delta record has a variable length (see
 * `GetDeltaSize` functions).
 *
 * @tparam Key_t A target key class.
 * @tparam Comp_t A comparator class for keys.
 */
template <class Key_t, class Comp_t>
class DeltaRecord : public PageHeader<Key_t, Comp_t>
{
 public:
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = Key_t;
  using Comp = Comp_t;
  using Header = PageHeader<Key, Comp>;
  using Node = NodeHeader<Key, Comp>;

 private:
  using Header::delta_type_;
  using Header::live_num_;
  using Header::next_;
  using Header::rec_num_;
  using Header::usage_;

 public:
  /*##########################################################################*
   * Public classes
   *##########################################################################*/

  /**
   * @brief A class to sort delta records.
   *
   */
  struct Record;

  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief Header length in bytes.
  static constexpr size_t kHeaderLen =
      sizeof(Header) + 2 * sizeof(Metadata) + sizeof(std::atomic_uint64_t);

  /*##########################################################################*
   * Public constructors for inserting/deleting records in leaf nodes
   *##########################################################################*/

  /**
   * @brief Construct a new delta record for inserting/modifying a record.
   *
   * @param delta_type An insert or modify delta.
   * @param key A key to be inserted.
   * @param key_len The length of a key.
   * @param payload The address of a payload to be inserted.
   * @param pay_len The length of a payload.
   * @note The page of this record must have `GetDeltaSize(key_len, pay_len)`
   * bytes.
   */
  DeltaRecord(  //
      const DeltaType delta_type,
      const Key& key,
      const size_t key_len,
      const void* payload,
      const size_t pay_len) noexcept
      : Header{kLeafLevel, delta_type}
      , meta_{kHeaderLen, key_len, key_len + pay_len}
  {
    static_assert(sizeof(DeltaRecord) == kHeaderLen);
    StoreKey(ShiftAddr(this, kHeaderLen), key, key_len);
    std::memcpy(ShiftAddr(this, kHeaderLen + key_len), payload, pay_len);
  }

  /**
   * @brief Construct a new delta record for deleting a record.
   *
   * @param key A key to be deleted.
   * @param key_len The length of a key.
   * @note The page of this record must have `GetDeltaSize(key_len, 0)` bytes.
   */
  DeltaRecord(  //
      const Key& key,
      const size_t key_len) noexcept
      : Header{kLeafLevel, kDelete}
      , meta_{kHeaderLen, key_len, key_len}
  {
    StoreKey(ShiftAddr(this, kHeaderLen), key, key_len);
  }

  /*##########################################################################*
   * Public constructors for performing SMOs
   *##########################################################################*/

  /**
   * @brief Construct a new delta record for insert-entry/merging a node.
   *
   * @param d_type An insert-entry or merge delta.
   * @param r_node A split/merged right node.
   * @param pid The page ID of a split right node or the address of a merged
   * node for merge deltas.
   * @note The page of this record must have `GetDeltaSize(r_node)` bytes.
   */
  DeltaRecord(  //
      const DeltaType d_type,
      const Node* r_node,
      const PageID pid) noexcept
      : Header{r_node->GetLevel() + static_cast<size_t>(d_type != kMerge), d_type}
  {
    SetIndexEntry(kHeaderLen, r_node, pid);
  }

  /**
   * @brief Construct a new delta record for deleting the index-entry of a
   * removed node.
   *
   * @param removed_node A consolidated node to be removed.
   * @param merged_pid The page ID of the left node that merges the removed
   * node.
   * @param removed_pid The page ID of the removed node.
   * @param merge_id The ID of the merge-operation that removes the node.
   * @note The page of this record must have `GetIndexDeleteSize(removed_node)`
   * bytes.
   * @note This delta keeps the page ID of the left (merging) node so that
   * searches for the removed range are directly redirected to the left node.
   * @note This delta also keeps the page ID of the removed node so that the
   * thread consolidating the parent can release the node after the parent
   * stops routing any key to it.
   */
  DeltaRecord(  //
      const Node* removed_node,
      const PageID merged_pid,
      const PageID removed_pid,
      const uint64_t merge_id) noexcept
      : Header{removed_node->GetLevel() + 1, kDelete}
  {
    std::memcpy(ShiftAddr(this, kHeaderLen), &removed_pid, kPtrLen);
    std::memcpy(ShiftAddr(this, kHeaderLen + kPtrLen), &merge_id, kPtrLen);
    SetIndexEntry(kHeaderLen + kSMOInfoLen, removed_node, merged_pid);
  }

  /**
   * @brief Construct a new delta record for removing a node.
   *
   * @param level The level of a target node.
   * @param l_pid The page ID of the left sibling (i.e., merging) node.
   * @param merge_id The ID of the merge-operation that removes the node.
   * @note The page of this record must have `GetRemoveNodeSize()` bytes.
   * @note This delta keeps the state of the merge-operation for releasing the
   * removed node (see `MarkMergeCommitted` and `MarkEntryConsolidated`).
   */
  DeltaRecord(  //
      const size_t level,
      const PageID l_pid,
      const uint64_t merge_id) noexcept
      : Header{level, kRemoveNode}
      , meta_{kHeaderLen, 0, kPtrLen}
  {
    std::memcpy(ShiftAddr(this, kHeaderLen), &l_pid, kPtrLen);
    const auto state = merge_id << kMergeIDShift;
    std::memcpy(ShiftAddr(this, kHeaderLen + kPtrLen), &state, kPtrLen);
  }

  /**
   * @brief Construct a new delta record for reserving merging.
   *
   * @param d_type A reserve-merge delta.
   * @param level The level of a target node.
   * @param l_pid The page ID of the left sibling (i.e., merging) node.
   * @note The page of this record must have `GetDeltaSize()` bytes.
   */
  DeltaRecord(  //
      const DeltaType d_type,
      const size_t level,
      const PageID l_pid) noexcept
      : Header{level, d_type}
      , meta_{kHeaderLen, 0, kPtrLen}
  {
    std::memcpy(ShiftAddr(this, kHeaderLen), &l_pid, kPtrLen);
  }

  /**
   * @brief Construct a new delta record for aborting merging.
   *
   * @param d_type An abort-merge delta.
   * @param level The level of a target node.
   * @note The page of this record must have `GetDeltaSize()` bytes.
   */
  DeltaRecord(  //
      const DeltaType d_type,
      const size_t level) noexcept
      : Header{level, d_type}
  {
  }

  DeltaRecord(const DeltaRecord&) = delete;
  DeltaRecord(DeltaRecord&&) noexcept = delete;

  auto operator=(const DeltaRecord&) -> DeltaRecord& = delete;
  auto operator=(DeltaRecord&&) noexcept -> DeltaRecord& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~DeltaRecord() = default;

  /*##########################################################################*
   * Public utilities for computing page sizes
   *##########################################################################*/

  /**
   * @param key_len The length of a key.
   * @param pay_len The length of a payload (zero for delete-deltas).
   * @return The size of a delta record in the leaf level.
   */
  [[nodiscard]]
  static constexpr auto
  GetDeltaSize(  //
      const size_t key_len,
      const size_t pay_len) noexcept  //
      -> size_t
  {
    return kHeaderLen + key_len + pay_len;
  }

  /**
   * @param node A target node.
   * @return The size of an index-entry/merge/index-delete delta record for a
   * node.
   */
  [[nodiscard]]
  static constexpr auto
  GetDeltaSize(                   //
      const Node* node) noexcept  //
      -> size_t
  {
    return kHeaderLen + node->GetLowKeyLen() + kPtrLen + node->GetHighKeyLen();
  }

  /**
   * @param node A removed node.
   * @return The size of an index-delete delta record for a node.
   */
  [[nodiscard]]
  static constexpr auto
  GetIndexDeleteSize(             //
      const Node* node) noexcept  //
      -> size_t
  {
    return GetDeltaSize(node) + kSMOInfoLen;
  }

  /**
   * @return The size of a remove-node delta record.
   */
  [[nodiscard]]
  static constexpr auto
  GetRemoveNodeSize() noexcept  //
      -> size_t
  {
    return kHeaderLen + kSMOInfoLen;
  }

  /**
   * @return The size of a reserve-merge/abort-merge delta record.
   */
  [[nodiscard]]
  static constexpr auto
  GetDeltaSize() noexcept  //
      -> size_t
  {
    return kHeaderLen + kPtrLen;
  }

  /**
   * @tparam Payload A class of payloads.
   * @return The maximum size of delta records in bytes.
   */
  template <class Payload>
  [[nodiscard]]
  static constexpr auto
  GetMaxDeltaSize() noexcept  //
      -> size_t
  {
    constexpr auto kKeyLen = IsVarLenData<Key>() ? kMaxVarKeySize : sizeof(Key);
    constexpr auto kPayLen = IsVarLenData<Payload>() ? kMaxVarPaySize : sizeof(Payload);
    constexpr auto kLeafLen = kHeaderLen + kKeyLen + kPayLen;
    constexpr auto kIndexLen = kHeaderLen + 2 * kKeyLen + kPtrLen + kSMOInfoLen;
    return (std::max(kLeafLen, kIndexLen) + kCacheAlign) & ~kCacheAlign;
  }

  /*##########################################################################*
   * Public getters/setters for a header
   *##########################################################################*/

  /**
   * @param threshold The number of delta records for invoking consolidation.
   * @param max_usage The maximum byte usage of nodes (without a header).
   * @retval true If this delta chain should be consolidated.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  NeedConsolidation(  //
      const size_t threshold,
      const size_t max_usage) const noexcept  //
      -> bool
  {
    return delta_type_ != kNotDelta && (rec_num_ >= threshold || usage_ > max_usage);
  }

  /**
   * @param max_usage The maximum byte usage of nodes (without a header).
   * @retval true If threads should wait for other threads performing SMOs.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  NeedWaitSMOs(                               //
      const size_t max_usage) const noexcept  //
      -> bool
  {
    return delta_type_ != kNotDelta && (rec_num_ >= kMaxDeltaRecordNum || usage_ > max_usage);
  }

  /**
   * @return The byte length of this delta record including its header.
   */
  [[nodiscard]]
  constexpr auto
  GetSize() const noexcept  //
      -> size_t
  {
    const auto info_len = (IsIndexDelete() || delta_type_ == kRemoveNode) ? kSMOInfoLen : 0;
    const auto rec_len = (delta_type_ == kRemoveNode) ? 0 : meta_.rec_len;
    return kHeaderLen + info_len + rec_len + high_meta_.key_len;
  }

  /**
   * @brief Get the next pointer of a delta record or a base node.
   *
   * @tparam T An expected class to be loaded.
   * @return A pointer to the next object.
   */
  template <class T = DeltaRecord*>
  [[nodiscard]]
  constexpr auto
  GetNext() const noexcept  //
      -> T
  {
    return reinterpret_cast<T>(next_);
  }

  /**
   * @brief Update the delta-modification type of this record with a given one.
   *
   * @param type A modification type to be updated.
   */
  constexpr void
  SetDeltaType(  //
      const DeltaType type) noexcept
  {
    delta_type_ = type;
  }

  /**
   * @brief Set a given pointer as the next one.
   *
   * @param next A pointer to be set as the next one.
   * @param diff The difference in node usage.
   * @param live_diff The difference in the number of live records.
   */
  void
  SetNext(  //
      const Header* next,
      const int64_t diff,
      const int64_t live_diff) noexcept
  {
    rec_num_ = (next->GetDeltaType() == kNotDelta) ? 1 : next->GetRecordCount() + 1;
    live_num_ = static_cast<uint64_t>(static_cast<int64_t>(next->GetLiveRecordCount()) + live_diff);
    usage_ = static_cast<uint64_t>(static_cast<int64_t>(next->GetUsage()) + diff);
    next_ = reinterpret_cast<uintptr_t>(next);
  }

  /*##########################################################################*
   * Public getters/setters for records
   *##########################################################################*/

  /**
   * @return The length of a key in this record.
   */
  [[nodiscard]]
  constexpr auto
  GetKeyLength() const noexcept  //
      -> size_t
  {
    return meta_.key_len;
  }

  /**
   * @return A key in this record.
   * @note For variable-length keys, the returned key refers to a thread-local
   * buffer.
   */
  [[nodiscard]]
  auto
  GetKey() const noexcept  //
      -> Key
  {
    return LoadKey<Key, kDeltaRecKey>(GetKeyAddr(meta_), meta_.key_len);
  }

  /**
   * @tparam T A class of expected payloads.
   * @return A payload in this record.
   */
  template <class T = void*>
  [[nodiscard]]
  auto
  GetPayload() const noexcept  //
      -> T
  {
    T payload;
    std::memcpy(static_cast<void*>(&payload), GetPayloadAddr(), sizeof(T));
    return payload;
  }

  /**
   * @return The page ID of the removed node of this index-delete delta.
   */
  [[nodiscard]]
  auto
  GetRemovedPID() const noexcept  //
      -> PageID
  {
    assert(IsIndexDelete());

    PageID pid{};
    std::memcpy(&pid, ShiftAddr(this, kHeaderLen), kPtrLen);
    return pid;
  }

  /**
   * @return The ID of the merge-operation of this index-delete/remove-node
   * delta.
   */
  [[nodiscard]]
  auto
  GetMergeID() const noexcept  //
      -> uint64_t
  {
    if (delta_type_ == kRemoveNode) return LoadMergeState() >> kMergeIDShift;

    assert(IsIndexDelete());
    uint64_t merge_id{};
    std::memcpy(&merge_id, ShiftAddr(this, kHeaderLen + kPtrLen), kPtrLen);
    return merge_id;
  }

  /**
   * @brief Record that the merge-operation of this remove-node delta has been
   * committed.
   *
   * @retval true If the index-entry of the removed node has been already
   * consolidated (i.e., the caller must release the removed node).
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  MarkMergeCommitted() const noexcept  //
      -> bool
  {
    const auto old = GetMergeState().fetch_or(kMergeCommitted, std::memory_order_acq_rel);
    return (old & kMergeCommitted) == 0 && (old & kEntryConsolidated) != 0;
  }

  /**
   * @brief Record that the index-delete delta of the removed node has been
   * consolidated.
   *
   * @retval true If the merge-operation has been already committed (i.e., the
   * caller must release the removed node).
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  MarkEntryConsolidated() const noexcept  //
      -> bool
  {
    const auto old = GetMergeState().fetch_or(kEntryConsolidated, std::memory_order_acq_rel);
    return (old & kEntryConsolidated) == 0 && (old & kMergeCommitted) != 0;
  }

  /**
   * @retval true If the merge-operation of this remove-node delta has been
   * committed.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  IsMergeCommitted() const noexcept  //
      -> bool
  {
    return (LoadMergeState() & kMergeCommitted) != 0;
  }

  /**
   * @return The number of threads that have acquired the right to help the SMO
   * related to this record.
   */
  [[nodiscard]]
  auto
  GetHelpCount() const noexcept  //
      -> uint64_t
  {
    return help_count_.load(std::memory_order_acquire);
  }

  /**
   * @brief Try acquiring the right to help the SMO related to this record.
   *
   * @param[in,out] count The number of helping threads read before waiting
   * (updated with the current value on failure).
   * @retval true If this thread acquires the right.
   * @retval false If another thread has acquired it after reading the count.
   * @note A frozen head of a delta chain or a reserve-merge delta is used to
   * identify the SMO that other threads wait for.
   */
  auto
  TryAcquireHelp(                      //
      uint64_t& count) const noexcept  //
      -> bool
  {
    return help_count_.compare_exchange_strong(count, count + 1, std::memory_order_acq_rel,
                                               std::memory_order_acquire);
  }

  /**
   * @retval true If this record is an index-delete delta.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  IsIndexDelete() const noexcept  //
      -> bool
  {
    return delta_type_ == kDelete && Header::GetLevel() > kLeafLevel;
  }

  /**
   * @brief Copy the key and payload in this record into given buffers.
   *
   * @param[out] key_buf An output buffer for a key.
   * @param[out] key_len The length of the copied key.
   * @param[out] pay_buf An output buffer for a payload.
   * @param[out] pay_len The length of the copied payload.
   * @retval true If this record is live (i.e., an insert/modify delta).
   * @retval false If this record is a delete delta (nothing is copied).
   */
  auto
  CopyRecordTo(  //
      void* key_buf,
      size_t& key_len,
      void* pay_buf,
      size_t& pay_len) const noexcept  //
      -> bool
  {
    if (delta_type_ == kDelete) return false;

    key_len = meta_.key_len;
    pay_len = meta_.GetPayloadLength();
    std::memcpy(key_buf, GetKeyAddr(meta_), key_len);
    std::memcpy(pay_buf, GetPayloadAddr(), pay_len);
    return true;
  }

  /**
   * @brief Copy a payload in this record into a given buffer.
   *
   * @param out An output buffer that has sufficient capacity.
   * @return The length of the copied payload.
   */
  auto
  CopyPayload(                   //
      void* out) const noexcept  //
      -> size_t
  {
    const auto pay_len = meta_.GetPayloadLength();
    std::memcpy(out, GetPayloadAddr(), pay_len);
    return pay_len;
  }

  /**
   * @return Metadata of an embedded record.
   */
  [[nodiscard]]
  constexpr auto
  GetRecordMeta() const noexcept  //
      -> Metadata
  {
    return meta_;
  }

  /**
   * @return The address of an embedded record.
   */
  [[nodiscard]]
  constexpr auto
  GetRecordAddr() const noexcept  //
      -> const void*
  {
    return GetKeyAddr(meta_);
  }

  /**
   * @retval true If an embedded record is the lowest key of a logical node
   * (i.e., the key remains as a logically deleted record even if deleted).
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  IsLowKey() const noexcept  //
      -> bool
  {
    return meta_.low_key;
  }

  /**
   * @brief Set whether an embedded record is the lowest key of a logical node.
   *
   * @param low_key A flag for indicating the lowest key.
   */
  constexpr void
  SetLowKey(  //
      const bool low_key) noexcept
  {
    meta_.low_key = static_cast<uint32_t>(low_key);
  }

  /*##########################################################################*
   * Public utilities for comparing keys
   *##########################################################################*/

  /**
   * @param key A target key to be compared.
   * @retval true If the key of this record is the same as a given one.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  HasSameKey(                //
      const Key& key) const  //
      -> bool
  {
    const auto rec_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(meta_), meta_.key_len);
    return !kLess(key, rec_key) && !kLess(rec_key, key);
  }

  /**
   * @brief Check whether a given key is in the key range of this record.
   *
   * @param key A target key to be compared.
   * @param closed A flag for indicating closed/open intervals (false checks
   * keys just less than a given key).
   * @retval true If the key is in the range (i.e., `low <= key < high` for
   * closed intervals and `low < key <= high` for open ones).
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  Include(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    const auto low_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(meta_), meta_.key_len);
    if (kLess(key, low_key) || (!closed && !kLess(low_key, key))) return false;

    const auto key_len = high_meta_.key_len;
    if (key_len == 0) return true;

    const auto high_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(high_meta_), key_len);
    return closed ? kLess(key, high_key) : !kLess(high_key, key);
  }

  /**
   * @brief Check whether a given key is beyond the key range of this record.
   *
   * @param key A target key to be compared.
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
      const bool closed) const  //
      -> bool
  {
    const auto key_len = high_meta_.key_len;
    if (key_len == 0) return false;

    const auto high_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(high_meta_), key_len);
    return closed ? !kLess(key, high_key) : kLess(high_key, key);
  }

  /**
   * @retval true If the key range of this record has no upper bound.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  IsRightmost() const noexcept  //
      -> bool
  {
    return high_meta_.key_len == 0;
  }

  /*##########################################################################*
   * Public utilities for consolidation
   *##########################################################################*/

  /**
   * @brief Insert this delta record to a given container.
   *
   * @param arr An array of sorted records into which this record is inserted.
   * @param[in,out] count The number of delta records.
   */
  void
  AddByInsertionSortTo(  //
      std::array<Record, kMaxDeltaRecordNum>& arr,
      size_t& count) const
  {
    // refer to a variable-length key in place to avoid copying it
    Record cur{Key{}, this};
    if constexpr (IsVarLenData<Key>()) {
      using KeyWOPtr = std::remove_pointer_t<Key>;
      cur.key = const_cast<Key>(static_cast<const KeyWOPtr*>(GetKeyAddr(meta_)));  // only read
    } else {
      cur.key = GetKey();
    }

    // search an inserting position
    size_t i = 0;
    for (; i < count && kLess(arr[i].key, cur.key); ++i) {
      // skip lower keys
    }

    // shift upper records if needed
    if (i >= count) {  // push back a new record
      ++count;
    } else if (kLess(cur.key, arr[i].key)) {  // insert a new record
      memmove(&(arr[i + 1]), &(arr[i]), sizeof(Record) * (count - i));
      ++count;
    } else {  // there is the latest record
      return;
    }
    arr[i] = std::move(cur);
  }

  /*##########################################################################*
   * Public class definitions
   *##########################################################################*/

  struct Record {
    /// @brief The key of a delta record.
    /// @note For variable-length keys, this refers to the key region in the
    /// delta record.
    Key key;

    /// @brief The address of a delta record.
    const DeltaRecord* ptr;
  };

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The level of leaf nodes.
  static constexpr size_t kLeafLevel = 0;

  /// @brief The length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /// @brief The length of SMO information (the page ID of a removed node or
  /// the left node and the state of a merge-operation).
  static constexpr size_t kSMOInfoLen = 2 * kPtrLen;

  /// @brief A flag for indicating that a merge-operation has been committed.
  static constexpr uint64_t kMergeCommitted = 0b01;

  /// @brief A flag for indicating that the index-delete delta of a removed
  /// node has been consolidated.
  static constexpr uint64_t kEntryConsolidated = 0b10;

  /// @brief The number of bits for the flags of merge states.
  static constexpr size_t kMergeIDShift = 2;

  /// @brief A comparator for keys.
  static constexpr Comp kLess{};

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
   * @return An address of the payload of an embedded record.
   */
  [[nodiscard]]
  constexpr auto
  GetPayloadAddr() const noexcept  //
      -> const void*
  {
    return ShiftAddr(this, meta_.offset + meta_.key_len);
  }

  /**
   * @return The state of a merge-operation in this remove-node delta.
   */
  [[nodiscard]]
  auto
  GetMergeState() const noexcept  //
      -> std::atomic_ref<uint64_t>
  {
    assert(delta_type_ == kRemoveNode);
    auto* addr = const_cast<void*>(ShiftAddr(this, kHeaderLen + kPtrLen));
    return std::atomic_ref<uint64_t>{*static_cast<uint64_t*>(addr)};
  }

  /**
   * @return The current state of a merge-operation in this remove-node delta.
   */
  [[nodiscard]]
  auto
  LoadMergeState() const noexcept  //
      -> uint64_t
  {
    return GetMergeState().load(std::memory_order_acquire);
  }

  /**
   * @brief Store the key range and page ID of an index-entry.
   *
   * @param offset An offset to the lowest key.
   * @param r_node A node that has the key range.
   * @param pid A page ID (or a node address) to be stored.
   */
  void
  SetIndexEntry(  //
      const size_t offset,
      const Node* r_node,
      const PageID pid) noexcept
  {
    // copy a lowest key
    const auto low_len = r_node->GetLowKeyLen();
    meta_ = Metadata{offset, low_len, low_len + kPtrLen};
    if (low_len > 0) {
      StoreKey(ShiftAddr(this, offset), r_node->GetLowKey(), low_len);
    }

    // set a sibling node
    const auto pid_offset = offset + low_len;
    std::memcpy(ShiftAddr(this, pid_offset), &pid, kPtrLen);

    // copy a highest key
    SetHighKey(pid_offset + kPtrLen, r_node);
  }

  /**
   * @brief Copy the highest key of a given node.
   *
   * @param offset An offset to the highest key.
   * @param node A node that has a highest key.
   */
  void
  SetHighKey(  //
      const size_t offset,
      const Node* node) noexcept
  {
    const auto high_key = node->GetHighKey();
    if (!high_key) return;

    const auto key_len = node->GetHighKeyLen();
    high_meta_ = Metadata{offset, key_len, key_len};
    StoreKey(ShiftAddr(this, offset), *high_key, key_len);
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // the states of merge-operations must be aligned for atomic operations.
  static_assert((kHeaderLen + kPtrLen) % std::atomic_ref<uint64_t>::required_alignment == 0);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief Metadata of an embedded record.
  Metadata meta_{};

  /// @brief Metadata of a highest key (only for index-entry/index-delete/merge
  /// deltas).
  Metadata high_meta_{};

  /// @brief The number of threads that have acquired the right to help the SMO
  /// related to this record.
  mutable std::atomic_uint64_t help_count_{};
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_
