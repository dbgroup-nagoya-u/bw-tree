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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_ITERATOR_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_ITERATOR_HPP_

// C++ standard libraries
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/memory/mapping_table.hpp>
#include <dbgroup/thread/epoch_guard.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/delta_chain.hpp"
#include "dbgroup/index/bw_tree/component/delta_record.hpp"
#include "dbgroup/index/bw_tree/component/inner_node.hpp"
#include "dbgroup/index/bw_tree/component/leaf_node.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"
#include "dbgroup/index/bw_tree/component/read_only.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree
{
/**
 * @brief A class for iterating through scan results of Bw-trees.
 *
 * This class reads each logical node as a snapshot when it reaches the node,
 * and it merges the sorted delta records and base nodes of the logical node in
 * forwarding. When this class reaches the end of a logical node, it searches
 * the next (or previous) logical node with the separator key to read the
 * latest records.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 * @tparam GC A class of garbage collectors containing the targets of Bw-trees.
 * @tparam kForward A flag for indicating forward or backward order.
 * @note Use `BwTree::Scan` or `BwTree::ScanBackward` to create this class
 * instead of calling its constructors directly.
 * @note The APIs of this class are not thread-safe.
 */
template <class Key,  //
          class Payload,
          class Comp,
          class GC,
          bool kForward = true>
class Iterator
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using KeyWOPtr = std::remove_pointer_t<Key>;
  using PageID = component::PageID;
  using ReturnCode = component::ReturnCode;
  using DeltaType = component::DeltaType;
  using Header = component::PageHeader<Key, Comp>;
  using LeafNode = component::LeafNode<Key, Comp>;
  using InnerNode = component::InnerNode<Key, Comp>;
  using DeltaRec = component::DeltaRecord<Key, Comp>;
  using Record = typename DeltaRec::Record;
  using DeltaChain = component::DeltaChain<Key, Comp>;
  using ReadOnlyOps = component::ReadOnly<Key, Comp, GC>;
  using SiblingMoves = component::SiblingMoves;
  using MappingTable = ::dbgroup::memory::MappingTable<GC>;
  using EpochGuard = ::dbgroup::thread::EpochGuard;

  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /// @brief A base node and the range of its records to be scanned.
  struct BaseRange;

 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct an empty iterator.
   *
   */
  constexpr Iterator() = default;

  /**
   * @brief Construct a new iterator object.
   *
   * @param begin_key A tuple of a begin key, its length, and its openness
   * (true=closed).
   * @param end_key A tuple of an end key, its length, and its openness
   * (true=closed).
   * @param mapping_table A mapping table of a tree.
   * @param root The page ID of the root node of a tree.
   * @param guard A guard instance to prevent nodes from being released.
   */
  Iterator(  //
      const ScanKey<Key>& begin_key,
      const ScanKey<Key>& end_key,
      const MappingTable* mapping_table,
      const std::atomic_uint64_t* root,
      EpochGuard guard)
      : mapping_table_{mapping_table}
      , root_{root}
      , guard_{std::move(guard)}
      , has_record_{true}
  {
    CopyEndKey(kForward ? end_key : begin_key);  // backward scans end at the begin key
    if constexpr (!kForward) {
      stack_.reserve(kExpectedTreeHeight);
    }
    const auto& start_key = kForward ? begin_key : end_key;
    Initialize(SearchStartNode(start_key), start_key);
    ++(*this);  // fetch the first record
  }

  Iterator(  //
      Iterator&& obj) noexcept
      : mapping_table_{obj.mapping_table_}
      , root_{obj.root_}
      , guard_{std::move(obj.guard_)}
      , stack_{std::move(obj.stack_)}
      , has_record_{std::exchange(obj.has_record_, false)}
      , is_end_{obj.is_end_}
      , records_{obj.records_}
      , delta_begin_{obj.delta_begin_}
      , delta_end_{obj.delta_end_}
      , nodes_{std::move(obj.nodes_)}
      , bases_{std::move(obj.bases_)}
      , base_idx_{obj.base_idx_}
      , key_len_{obj.key_len_}
      , pay_len_{obj.pay_len_}
  {
    CopyEndKey(obj.end_key_);
    std::memcpy(&key_[0], &(obj.key_[0]), kMaxKeySize);
    std::memcpy(&payload_[0], &(obj.payload_[0]), kMaxPaySize);
  }

  auto
  operator=(                    //
      Iterator&& rhs) noexcept  //
      -> Iterator&
  {
    if (this == &rhs) return *this;

    mapping_table_ = rhs.mapping_table_;
    root_ = rhs.root_;
    CopyEndKey(rhs.end_key_);
    guard_ = std::move(rhs.guard_);
    stack_ = std::move(rhs.stack_);
    has_record_ = std::exchange(rhs.has_record_, false);
    is_end_ = rhs.is_end_;
    records_ = rhs.records_;
    delta_begin_ = rhs.delta_begin_;
    delta_end_ = rhs.delta_end_;
    nodes_ = std::move(rhs.nodes_);
    bases_ = std::move(rhs.bases_);
    base_idx_ = rhs.base_idx_;
    key_len_ = rhs.key_len_;
    pay_len_ = rhs.pay_len_;
    std::memcpy(&key_[0], &(rhs.key_[0]), kMaxKeySize);
    std::memcpy(&payload_[0], &(rhs.payload_[0]), kMaxPaySize);
    return *this;
  }

  // forbid copying
  Iterator(const Iterator&) = delete;
  auto operator=(const Iterator&) -> Iterator& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the iterator object.
   *
   */
  ~Iterator() = default;

  /*##########################################################################*
   * Public operators for iterators
   *##########################################################################*/

  /**
   * @retval true If this iterator indicates a live record.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr explicit
  operator bool() const noexcept
  {
    return has_record_;
  }

  /**
   * @return A pair of a key and a payload indicated by the iterator.
   */
  [[nodiscard]]
  auto
  operator*() const noexcept  //
      -> std::pair<ReadOnly<Key>, ReadOnly<Payload>>
  {
    return {GetKey(), GetPayload()};
  }

  /**
   * @brief Forward this iterator.
   *
   */
  void
  operator++()
  {
    while (true) {
      // skip base nodes whose records have been scanned
      for (; base_idx_ < bases_.size(); ++base_idx_) {
        const auto& base = bases_[base_idx_];
        if (base.begin < base.end) break;
      }
      auto* base = (base_idx_ < bases_.size()) ? &(bases_[base_idx_]) : nullptr;

      if (delta_begin_ < delta_end_) {
        const auto& [d_key, delta] = records_[kForward ? delta_begin_ : delta_end_ - 1];
        if (base) {
          const auto key = base->node->GetKey(kForward ? base->begin : base->end - 1);
          if (Precede(key, d_key)) {  // the next record is in the base node
            if (CopyBaseRecord(*base)) return;
            continue;
          }
          if (!Precede(d_key, key)) {  // the record has been updated by the delta
            PopBasePos(*base);
          }
        }

        // the next record is in the delta records
        if constexpr (kForward) {
          ++delta_begin_;
        } else {
          --delta_end_;
        }
        if (delta->CopyRecordTo(&key_[0], key_len_, &payload_[0], pay_len_)) return;
        continue;  // skip deleted records
      }

      if (base) {  // records remain only in base nodes
        if (CopyBaseRecord(*base)) return;
        continue;
      }

      if (is_end_) {  // reach the end position
        has_record_ = false;
        return;
      }

      // go to the next logical node with its separator key
      const DeltaRec* head{};
      auto closed = kClosed;
      if constexpr (kForward) {
        const auto* high_node = static_cast<const LeafNode*>(nodes_.front());
        key_len_ = high_node->CopyHighKeyTo(&key_[0]);
        head = SiblingScan(high_node->template GetNext<PageID>(), GetSearchKey(), key_len_);
      } else {
        const auto* low_node = static_cast<const LeafNode*>(nodes_.back());
        key_len_ = low_node->CopyLowKeyTo(&key_[0]);
        head = SiblingScanReverse(GetSearchKey(), key_len_);
        closed = kOpen;
      }
      Initialize(head, std::make_tuple(GetSearchKey(), key_len_, closed));
    }
  }

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return A key indicated by the iterator.
   * @note For variable-length keys, this function returns the read-only
   * pointer to an internal buffer, which is invalidated by forwarding or
   * destructing this iterator.
   */
  [[nodiscard]]
  auto
  GetKey() const noexcept  //
      -> ReadOnly<Key>
  {
    if constexpr (IsVarLenData<Key>()) {
      return reinterpret_cast<ReadOnly<Key>>(&key_[0]);
    } else {
      return *reinterpret_cast<const Key*>(&key_[0]);
    }
  }

  /**
   * @return A payload indicated by the iterator.
   * @note For variable-length payloads, this function returns the read-only
   * pointer to an internal buffer, which is invalidated by forwarding or
   * destructing this iterator.
   */
  [[nodiscard]]
  auto
  GetPayload() const noexcept  //
      -> ReadOnly<Payload>
  {
    if constexpr (IsVarLenData<Payload>()) {
      return reinterpret_cast<ReadOnly<Payload>>(&payload_[0]);
    } else {
      return *reinterpret_cast<const Payload*>(&payload_[0]);
    }
  }

  /**
   * @return The length of a key indicated by the iterator.
   */
  [[nodiscard]]
  constexpr auto
  GetKeyLength() const noexcept  //
      -> size_t
  {
    return key_len_;
  }

  /**
   * @return The length of a payload indicated by the iterator.
   */
  [[nodiscard]]
  constexpr auto
  GetPayloadLength() const noexcept  //
      -> size_t
  {
    return pay_len_;
  }

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief An expected maximum height of a tree.
  static constexpr size_t kExpectedTreeHeight = component::kExpectedTreeHeight;

  /// @brief The maximum length of keys.
  static constexpr size_t kMaxKeySize = MaxSize<Key, kMaxVarKeySize>();

  /// @brief The maximum length of payloads.
  static constexpr size_t kMaxPaySize = MaxSize<Payload, kMaxVarPaySize>();

  /// @brief A comparator for keys.
  static constexpr Comp kLess{};

  /*##########################################################################*
   * Internal utilities for searching nodes
   *##########################################################################*/

  /**
   * @brief Search the leaf node that includes a key to start scanning.
   *
   * @param start_key An optional key to start scanning (i.e., the begin key
   * for forward scans and the end key for backward scans).
   * @return The head of the leaf node to start scanning.
   * @note Backward scans retain the stack of traversed nodes for searching
   * previous leaf nodes.
   */
  [[nodiscard]]
  auto
  SearchStartNode(                    //
      const ScanKey<Key>& start_key)  //
      -> const DeltaRec*
  {
    if constexpr (kForward) {
      if (!start_key) return mapping_table_->template Load<DeltaRec>(SearchLeftmostLeaf());

      const auto& [key, key_len, closed] = *start_key;
      std::vector<PageID> stack{};
      stack.reserve(kExpectedTreeHeight);
      SiblingMoves moves{};
      ReadOnlyOps::SearchNode(*mapping_table_, *root_, stack, key, key_len, kClosed, moves);
      return ReadOnlyOps::GetHead(*mapping_table_, *root_, key, key_len, kClosed, stack, moves);
    } else {
      if (!start_key) return SearchRightmostLeaf();

      const auto& [key, key_len, closed] = *start_key;
      SiblingMoves moves{};
      ReadOnlyOps::SearchNode(*mapping_table_, *root_, stack_, key, key_len, closed, moves);
      return ReadOnlyOps::GetHead(*mapping_table_, *root_, key, key_len, closed, stack_, moves);
    }
  }

  /**
   * @brief Search the leftmost leaf node in a tree.
   *
   * @return The page ID of the leftmost leaf node.
   * @note The leftmost node in each level is never removed, and so this
   * function only follows the leftmost child of each bottom base node.
   */
  [[nodiscard]]
  auto
  SearchLeftmostLeaf() const noexcept  //
      -> PageID
  {
    auto pid = root_->load(kRelaxed);
    while (true) {
      const auto* head = mapping_table_->template Load<DeltaRec>(pid);
      if (head->GetLevel() == 0) return pid;
      pid = static_cast<const InnerNode*>(DeltaChain::GetBaseNode(head))->GetLeftmostChild();
    }
  }

  /**
   * @brief Search the rightmost leaf node in a tree.
   *
   * @return The head of the rightmost leaf node.
   * @note This function records traversed nodes in the stack of this
   * iterator.
   */
  auto
  SearchRightmostLeaf()  //
      -> const DeltaRec*
  {
    stack_.emplace_back(root_->load(kRelaxed));
    SiblingMoves moves{};
    const auto* head = mapping_table_->template Load<DeltaRec>(stack_.back());
    for (uintptr_t out_ptr{}; true;) {
      const auto is_leaf = head->GetLevel() == 0;
      const auto rc = DeltaChain::SearchRightmost(head, out_ptr);
      if (rc == ReturnCode::kKeyIsInSibling) [[unlikely]] {
        head = ReadOnlyOps::MoveToSibling(  //
            *mapping_table_, out_ptr, nullptr, 0, kClosed, stack_, moves);
        if (!head) {
          if (stack_.empty()) {
            stack_.emplace_back(root_->load(kRelaxed));
          }
          head = mapping_table_->template Load<DeltaRec>(stack_.back());
        }
        continue;
      }

      if (rc == ReturnCode::kRecordFound) {
        const auto* entry_d = reinterpret_cast<const DeltaRec*>(out_ptr);
        stack_.emplace_back(entry_d->template GetPayload<PageID>());
      } else {  // reach a base node
        if (is_leaf) return head;
        const auto* node = reinterpret_cast<const InnerNode*>(out_ptr);
        stack_.emplace_back(node->GetChild(node->GetRecordCount() - 1));
      }
      head = mapping_table_->template Load<DeltaRec>(stack_.back());
    }
  }

  /**
   * @brief Get the head of a sibling node for continuing a scan.
   *
   * @param pid The page ID of a sibling node.
   * @param key A begin key (i.e., the highest key of the previous node).
   * @param key_len The length of the search key.
   * @return The head of a logical node that includes the begin key.
   * @note If the sibling node has been merged into its left sibling, this
   * function returns the head of the left one.
   */
  [[nodiscard]]
  auto
  SiblingScan(  //
      const PageID pid,
      const Key& key,
      const size_t key_len) const  //
      -> const DeltaRec*
  {
    std::vector<PageID> stack{};
    stack.reserve(kExpectedTreeHeight);
    stack.emplace_back(pid);
    SiblingMoves moves{};
    return ReadOnlyOps::GetHead(*mapping_table_, *root_, key, key_len, kClosed, stack, moves);
  }

  /**
   * @brief Get the head of the previous leaf node for continuing a backward
   * scan.
   *
   * @param key An end key (i.e., the lowest key of the current node).
   * @param key_len The length of the search key.
   * @return The head of a logical node that includes keys just less than the
   * end key.
   * @note This function resumes searching from the lowest ancestor in the
   * stack of this iterator whose key range includes keys less than the end
   * key.
   */
  auto
  SiblingScanReverse(  //
      const Key& key,
      const size_t key_len)  //
      -> const DeltaRec*
  {
    stack_.pop_back();  // the current leaf node
    while (!stack_.empty()) {
      const auto* head = mapping_table_->template Load<DeltaRec>(stack_.back());
      if (head->GetDeltaType() == DeltaType::kRemoveNode) {
        // the node has been merged, so check its left sibling
        stack_.back() = head->template GetPayload<PageID>();
        continue;
      }

      // the lowest key of a logical node is in its bottom base node
      const auto* node = static_cast<const InnerNode*>(DeltaChain::GetBaseNode(head));
      if (node->IsLeftmost() || kLess(node->GetLowKey(), key)) break;
      stack_.pop_back();
    }

    SiblingMoves moves{};
    ReadOnlyOps::SearchNode(*mapping_table_, *root_, stack_, key, key_len, kOpen, moves);
    return ReadOnlyOps::GetHead(*mapping_table_, *root_, key, key_len, kOpen, stack_, moves);
  }

  /*##########################################################################*
   * Internal utilities for scanning records
   *##########################################################################*/

  /**
   * @return The current key for searching the next logical node.
   * @note Search functions in this tree receive keys as `Key`, so this
   * function returns the internal buffer without `const` for variable-length
   * keys.
   */
  [[nodiscard]]
  auto
  GetSearchKey() noexcept  //
      -> Key
  {
    if constexpr (IsVarLenData<Key>()) {
      return reinterpret_cast<Key>(&key_[0]);
    } else {
      return *reinterpret_cast<const Key*>(&key_[0]);
    }
  }

  /**
   * @param lhs A key to be compared.
   * @param rhs Another key to be compared.
   * @retval true If `lhs` is scanned before `rhs`.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  Precede(  //
      const Key& lhs,
      const Key& rhs)  //
      -> bool
  {
    if constexpr (kForward) {
      return kLess(lhs, rhs);
    } else {
      return kLess(rhs, lhs);
    }
  }

  /**
   * @brief Set the end key of a scan range.
   *
   * @param end_key An end key given from a user or another iterator.
   * @note Variable-length keys are copied into this iterator so that callers
   * can release them.
   */
  void
  CopyEndKey(  //
      const ScanKey<Key>& end_key) noexcept
  {
    end_key_ = end_key;
    if constexpr (IsVarLenData<Key>()) {
      if (!end_key_) return;

      auto& [key, key_len, closed] = *end_key_;
      std::memcpy(&end_key_buf_[0], key, key_len);
      key = std::bit_cast<Key>(&end_key_buf_[0]);
    }
  }

  /**
   * @brief Prepare the records of a given logical node for scanning.
   *
   * @param head The head of a target logical node.
   * @param start_key An optional key to start scanning in the node.
   * @note This function does not merge records; base and delta records are
   * merged in forwarding this iterator.
   */
  void
  Initialize(  //
      const DeltaRec* head,
      const ScanKey<Key>& start_key)
  {
    nodes_.clear();
    delta_begin_ = 0;
    delta_end_ = DeltaChain::Sort(head, records_, nodes_);

    // check whether this logical node includes the end of scanning
    if constexpr (kForward) {
      const auto* high_node = static_cast<const LeafNode*>(nodes_.front());
      const auto high_key = high_node->GetHighKey();
      is_end_ = !high_key;
      if (high_key && end_key_) {
        const auto& [e_key, e_len, e_closed] = *end_key_;
        is_end_ = e_closed ? kLess(e_key, *high_key) : !kLess(*high_key, e_key);
      }
    } else {
      const auto* low_node = static_cast<const LeafNode*>(nodes_.back());
      is_end_ = low_node->IsLeftmost();
      if (!is_end_ && end_key_) {
        is_end_ = !kLess(std::get<0>(*end_key_), low_node->GetLowKey());
      }
    }

    // compute the scan ranges of delta records
    // NOTE: GCC reports false positives for the copied optional keys.
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
    ScanKey<Key> low_key = start_key;
    ScanKey<Key> high_key = is_end_ ? end_key_ : std::nullopt;
    if constexpr (!kForward) {
      std::swap(low_key, high_key);
    }
    if (low_key) {
      const auto& [key, key_len, closed] = *low_key;
      delta_begin_ = SearchDeltaPos(key, !closed);
    }
    if (high_key) {
      const auto& [key, key_len, closed] = *high_key;
      delta_end_ = SearchDeltaPos(key, closed);
    }

    // compute the scan ranges of base nodes in scanning order
    bases_.clear();
    base_idx_ = 0;
    const auto node_num = nodes_.size();
    for (size_t i = 0; i < node_num; ++i) {
      const auto* node = static_cast<const LeafNode*>(nodes_[kForward ? node_num - 1 - i : i]);
      auto& base = bases_.emplace_back(BaseRange{node, 0, node->GetRecordCount()});
      if (low_key) {
        const auto& [key, key_len, closed] = *low_key;
        base.begin = SearchBasePos(node, key, key_len, !closed);
      }
      if (high_key) {
        const auto& [key, key_len, closed] = *high_key;
        base.end = SearchBasePos(node, key, key_len, closed);
      }
    }
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
  }

  /**
   * @param key A search key.
   * @param include_eq A flag for counting records with the same key.
   * @return The number of sorted delta records whose keys are less than (or
   * equal to if `include_eq` is true) a given key.
   * @note This function must be called before narrowing the scan range of
   * delta records.
   */
  [[nodiscard]]
  auto
  SearchDeltaPos(  //
      const Key& key,
      const bool include_eq) const  //
      -> size_t
  {
    size_t pos = 0;
    for (; pos < delta_end_; ++pos) {
      const auto& d_key = records_[pos].key;
      if (kLess(key, d_key) || (!include_eq && !kLess(d_key, key))) break;
    }
    return pos;
  }

  /**
   * @param node A base node.
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param include_eq A flag for counting a record with the same key.
   * @return The number of records in a given node whose keys are less than
   * (or equal to if `include_eq` is true) a given key.
   * @note A logically deleted record with the same key is not counted, but
   * it is skipped in scanning.
   */
  [[nodiscard]]
  static auto
  SearchBasePos(  //
      const LeafNode* node,
      const Key& key,
      const size_t key_len,
      const bool include_eq)  //
      -> size_t
  {
    const auto [rc, pos] = node->SearchRecord(key, key_len);
    return pos + static_cast<size_t>(include_eq && rc == ReturnCode::kRecordFound);
  }

  /**
   * @brief Remove the next record from the scan range of a base node.
   *
   * @param base A base node and its scan range.
   * @return The position of the removed record.
   */
  static constexpr auto
  PopBasePos(                    //
      BaseRange& base) noexcept  //
      -> size_t
  {
    if constexpr (kForward) {
      return base.begin++;
    } else {
      return --base.end;
    }
  }

  /**
   * @brief Copy the next record in a base node and remove it from the scan
   * range.
   *
   * @param base A base node and its scan range.
   * @retval true If the record is live.
   * @retval false If the record is logically deleted.
   */
  auto
  CopyBaseRecord(                //
      BaseRange& base) noexcept  //
      -> bool
  {
    const auto pos = PopBasePos(base);
    return base.node->CopyRecordTo(pos, &key_[0], key_len_, &payload_[0], pay_len_);
  }

  /*##########################################################################*
   * Internal class definitions
   *##########################################################################*/

  struct BaseRange {
    /// @brief A base node in a logical node.
    const LeafNode* node{};

    /// @brief The begin position of the remaining records.
    size_t begin{};

    /// @brief The end position of the remaining records.
    size_t end{};
  };

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A mapping table of a source tree.
  const MappingTable* mapping_table_{};

  /// @brief The page ID of the root node of a source tree.
  const std::atomic_uint64_t* root_{};

  /// @brief The key to finish scanning (i.e., the begin key for backward
  /// scans).
  ScanKey<Key> end_key_{};

  /// @brief A buffer for retaining a variable-length end key.
  alignas(alignof(KeyWOPtr)) std::byte end_key_buf_[IsVarLenData<Key>() ? kMaxVarKeySize : 1]{};

  /// @brief A guard instance to prevent nodes from being released.
  EpochGuard guard_{};

  /// @brief A stack of traversed nodes.
  /// @note This field is only used for backward scans.
  std::vector<PageID> stack_{};

  /// @brief A flag for indicating whether this iterator has a live record.
  bool has_record_{};

  /// @brief A flag for indicating whether the current logical node includes
  /// the end of scanning.
  bool is_end_{};

  /// @brief The sorted delta records in the current logical node.
  std::array<Record, kMaxDeltaRecordNum> records_;

  /// @brief The begin position of the remaining delta records.
  size_t delta_begin_{};

  /// @brief The end position of the remaining delta records.
  size_t delta_end_{};

  /// @brief The base nodes in the current logical node (from the highest
  /// one).
  std::vector<const Header*> nodes_{};

  /// @brief The base nodes and their scan ranges in scanning order.
  std::vector<BaseRange> bases_{};

  /// @brief The index of the current base node.
  size_t base_idx_{};

  /// @brief The key of the current record.
  alignas(alignof(KeyWOPtr)) std::byte key_[kMaxKeySize];

  /// @brief The length of the current key.
  size_t key_len_{};

  /// @brief The payload of the current record.
  alignas(alignof(WOPtr<Payload>)) std::byte payload_[kMaxPaySize];

  /// @brief The length of the current payload.
  size_t pay_len_{};
};

}  // namespace dbgroup::index::bw_tree

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_ITERATOR_HPP_
