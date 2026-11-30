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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_BW_TREE_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_BW_TREE_HPP_

// C++ standard libraries
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstring>
#include <functional>
#include <future>
#include <iterator>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/fix_len_wrapper.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/memory/epoch_based_gc.hpp>
#include <dbgroup/memory/mapping_table.hpp>
#include <dbgroup/thread/epoch_guard.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/delta_chain.hpp"
#include "dbgroup/index/bw_tree/component/delta_record.hpp"
#include "dbgroup/index/bw_tree/component/inner_node.hpp"
#include "dbgroup/index/bw_tree/component/leaf_node.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree
{
/*############################################################################*
 * Type functions for garbage collectors
 *############################################################################*/

/**
 * @brief A type function for adding the targets of Bw-trees to garbage
 * collectors.
 *
 * This function adds the delta pages of both fixed-length and variable-length
 * data and `PageIDTarget`, so that the resulting garbage collector (and the
 * mapping table using it) can be shared among Bw-trees with any keys and
 * payloads.
 *
 * @tparam GC A class of garbage collectors with variadic target classes
 * (e.g., `EpochBasedGC<Targets...>`).
 * @note This function does not add targets that `GC` already contains.
 */
template <class GC>
struct AddBwTreeTargets {
  /// @brief A class of garbage collectors containing the targets of Bw-trees.
  using type = ::dbgroup::memory::AddPageIDTarget_t<
      component::AddGCTarget_t<component::AddGCTarget_t<GC, component::DeltaPage<true>>,
                               component::DeltaPage<false>>>;
};

/**
 * @brief An alias for adding the targets of Bw-trees to garbage collectors.
 *
 * @tparam GC A class of garbage collectors with variadic target classes
 * (e.g., `EpochBasedGC<Targets...>`).
 */
template <class GC>
using AddBwTreeTargets_t = typename AddBwTreeTargets<GC>::type;

/*############################################################################*
 * Bw-trees
 *############################################################################*/

/**
 * @brief A class for representing Bw-trees.
 *
 * This class provides the standard APIs, which accept both fixed-length and
 * variable-length payloads and output payloads via `PayloadBuf`.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 * @tparam GC A class of garbage collectors containing the targets of Bw-trees
 * (see `AddBwTreeTargets`).
 * @tparam Delta A class for representing delta updates.
 */
template <class Key,
          class Payload,
          class Comp = ::std::less<Key>,
          class GC = AddBwTreeTargets_t<::dbgroup::memory::EpochBasedGC<>>,
          class Delta = Payload>
class BwTree
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Clock = std::chrono::steady_clock;
  using KeyWOPtr = std::remove_pointer_t<Key>;
  using PageID = uint64_t;
  using DeltaPage = component::DeltaPage<!IsVarLenData<Key>() && !IsVarLenData<Payload>()>;
  using ReturnCode = component::ReturnCode;
  using DeltaType = component::DeltaType;
  using Header = component::PageHeader<Key, Comp>;
  using NodeHeader = component::NodeHeader<Key, Comp>;
  using LeafNode = component::LeafNode<Key, Comp>;
  using InnerNode = component::InnerNode<Key, Comp>;
  using DeltaRec = component::DeltaRecord<Key, Comp>;
  using Record = typename DeltaRec::Record;
  using DeltaChain = component::DeltaChain<Key, Comp>;
  using NodeGC = GC;
  using MappingTable = ::dbgroup::memory::MappingTable<NodeGC>;
  using EpochGuard = ::dbgroup::thread::EpochGuard;
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;
  template <class Entry>
  using BulkIter = typename std::vector<Entry>::const_iterator;
  using NodeEntry = std::tuple<Key, PageID, size_t>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class of keys.
  using KeyType = Key;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index::PayloadBuf<Payload, kMaxVarPaySize>;

  /**
   * @brief A class for iterating through scan results.
   *
   * @tparam kForward A flag for indicating forward or backward order.
   * @note The APIs of this class are not thread-safe.
   */
  template <bool kForward = true>
  class Iterator;

  /**
   * @brief A class for constructing Bw-trees with given parameters.
   *
   * If a mapping table is given, the built Bw-tree shares it (and its garbage
   * collector), and so the page size and the parameters of garbage collection
   * are ignored.
   */
  class Builder;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new standalone BwTree object.
   *
   * @param page_size The page size for each node (default: `kDefaultPageSize`).
   * @param gc_interval_ms The interval of garbage collection in milliseconds
   * (default: `kDefaultGCTime`).
   * @param gc_thread_num The number of worker threads for garbage collection
   * (default: `kDefaultGCThreadNum`).
   * @param delta_threshold The number of delta records for invoking
   * consolidation (default: `2 * log2(page_size / 128)`).
   * @param min_node_size The size threshold for invoking a merge-operation
   * (default: `page_size / 8` or `max_merged_size` if smaller).
   * @param max_merged_size The maximum size of merged nodes (default:
   * `page_size / 2`).
   * @param helping_wait_us The time for waiting for other threads before
   * helping their SMOs [us] (default: `kDefaultHelpingWaitTime`).
   * @throws std::invalid_argument If the page size, the threshold of delta
   * records, the maximum size of merged nodes, or the size threshold for
   * invoking a merge-operation is invalid.
   * @note This Bw-tree exclusively owns its garbage collector and mapping
   * table.
   */
  explicit BwTree(  //
      const size_t page_size = kDefaultPageSize,
      const size_t gc_interval_ms = kDefaultGCTime,
      const size_t gc_thread_num = kDefaultGCThreadNum,
      const std::optional<size_t> delta_threshold = std::nullopt,
      const std::optional<size_t> min_node_size = std::nullopt,
      const std::optional<size_t> max_merged_size = std::nullopt,
      const size_t helping_wait_us = kDefaultHelpingWaitTime)
      : page_size_{VerifyPageSize(page_size)}
      , delta_threshold_{VerifyDeltaThreshold(delta_threshold, page_size_)}
      , max_merged_size_{VerifyMaxMergedSize(max_merged_size, page_size_)}
      , min_node_size_{VerifyMinNodeSize(min_node_size, page_size_, max_merged_size_)}
      , helping_wait_time_{static_cast<int64_t>(helping_wait_us)}
      , mapping_table_{std::make_shared<MappingTable>(
            page_size_, std::make_shared<NodeGC>(gc_interval_ms, gc_thread_num))}
      , is_standalone_{true}
  {
    CreateEmptyRoot();
  }

  /**
   * @brief Construct a new BwTree object with a shared mapping table.
   *
   * @param mapping_table A mapping table shared with other indexes.
   * @param delta_threshold The number of delta records for invoking
   * consolidation (default: `2 * log2(page_size / 128)`).
   * @param min_node_size The size threshold for invoking a merge-operation
   * (default: `page_size / 8` or `max_merged_size` if smaller).
   * @param max_merged_size The maximum size of merged nodes (default:
   * `page_size / 2`).
   * @param helping_wait_us The time for waiting for other threads before
   * helping their SMOs [us] (default: `kDefaultHelpingWaitTime`).
   * @throws std::invalid_argument If the mapping table is `nullptr`, or its
   * page size, the threshold of delta records, the maximum size of merged
   * nodes, or the size threshold for invoking a merge-operation is invalid.
   * @note This Bw-tree uses the page size of `mapping_table` for its nodes and
   * the garbage collector owned by `mapping_table`.
   * @note Users are responsible for releasing the garbage collector and
   * mapping table in a correct order (e.g., releasing all the owners of the
   * garbage collector except for the mapping table before destroying the
   * table).
   */
  explicit BwTree(  //
      std::shared_ptr<MappingTable> mapping_table,
      const std::optional<size_t> delta_threshold = std::nullopt,
      const std::optional<size_t> min_node_size = std::nullopt,
      const std::optional<size_t> max_merged_size = std::nullopt,
      const size_t helping_wait_us = kDefaultHelpingWaitTime)
      : page_size_{VerifyPageSize(VerifyMappingTable(mapping_table.get()))}
      , delta_threshold_{VerifyDeltaThreshold(delta_threshold, page_size_)}
      , max_merged_size_{VerifyMaxMergedSize(max_merged_size, page_size_)}
      , min_node_size_{VerifyMinNodeSize(min_node_size, page_size_, max_merged_size_)}
      , helping_wait_time_{static_cast<int64_t>(helping_wait_us)}
      , mapping_table_{std::move(mapping_table)}
  {
    CreateEmptyRoot();
  }

  BwTree(const BwTree&) = delete;
  BwTree(BwTree&&) = delete;

  auto operator=(const BwTree&) -> BwTree& = delete;
  auto operator=(BwTree&&) -> BwTree& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the BwTree object.
   *
   * This destructor releases delta records. A standalone Bw-tree leaves the
   * remaining base nodes to its mapping table, whereas a Bw-tree with a shared
   * mapping table releases them and their page IDs by itself.
   *
   * @note Deleting page IDs throws an exception only if memory is exhausted
   * during cleanup, so terminating is acceptable.
   */
  ~BwTree()  // NOLINT(bugprone-exception-escape)
  {
    std::vector<PageID> pids{root_.load(kRelaxed)};
    while (!pids.empty()) {
      const auto pid = pids.back();
      pids.pop_back();

      // removed nodes are released with index-delete deltas, and so they are
      // not reachable here
      auto* page = mapping_table_->template Load<Header>(pid);
      assert(page->GetDeltaType() != DeltaType::kRemoveNode);

      // check child nodes before releasing delta records
      if (page->GetLevel() > 0) {
        DeltaChain::CollectChildren(static_cast<const DeltaRec*>(page), pids);
      }

      // release delta records
      while (page->GetDeltaType() != DeltaType::kNotDelta) {
        const auto* rec = static_cast<const DeltaRec*>(page);
        if (rec->GetDeltaType() == DeltaType::kMerge) {
          FreeNode(rec->template GetPayload<void*>());
        } else if (rec->IsIndexDelete()) {
          ReleaseRemovedNode(rec);
        }
        page = rec->template GetNext<Header*>();
        ::dbgroup::memory::Release<DeltaPage>(rec);
      }

      if (is_standalone_) {
        // leave a base node in the mapping table
        mapping_table_->Store(pid, page);
      } else {
        // the shared mapping table may outlive this tree
        FreeNode(page);
        mapping_table_->Store(pid, nullptr);
        mapping_table_->DeletePageID(pid);
      }
    }
  }

  /*##########################################################################*
   * Public read APIs
   *##########################################################################*/

  /**
   * @brief Read the payload corresponding to a given key if it exists.
   *
   * @param[in] key A search key.
   * @param[in] key_len The length of a target key.
   * @param[out] out A buffer for storing a read payload (ignored if nullptr).
   * @retval true If the key exists.
   * @retval false Otherwise.
   * @throws std::invalid_argument If the key length is invalid.
   * @note If this function returns false, the contents of `out` are
   * unspecified.
   */
  auto
  Read(  //
      const Key& key,
      const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    component::VerifyKeyLength<Key>(key_len);
    const auto guard = gc_->CreateEpochGuard();

    std::vector<PageID> stack{};
    SiblingMoves moves{};
    SearchNode<kForRead>(stack, key, kClosed, moves);
    return ReadPayload(key, stack, moves, out);
  }

  /**
   * @brief Perform a range scan in forward order with given keys.
   *
   * @param begin_key A tuple of a begin key, its length, and its openness
   * (true=closed).
   * @param end_key A tuple of an end key, its length, and its openness
   * (true=closed).
   * @return An iterator for accessing scanned records in forward order.
   * @throws std::invalid_argument If the length of a given key is invalid.
   * @note The iterator reads each logical node as a snapshot when it reaches
   * the node, and it prevents GC from releasing nodes until it is destroyed.
   */
  [[nodiscard]]
  auto
  Scan(  //
      const ScanKey& begin_key = std::nullopt,
      const ScanKey& end_key = std::nullopt)
  {
    VerifyScanKeys(begin_key, end_key);
    auto guard = gc_->CreateEpochGuard();

    const DeltaRec* head{};
    if (begin_key) {
      const auto& key = std::get<0>(*begin_key);
      std::vector<PageID> stack{};
      SiblingMoves moves{};
      SearchNode<kForRead>(stack, key, kClosed, moves);
      head = GetHeadForRead(key, kClosed, stack, moves);
    } else {
      head = mapping_table_->template Load<DeltaRec>(SearchLeftmostLeaf());
    }

    constexpr bool kForward = true;
    return Iterator<kForward>{this, head, begin_key, end_key, std::move(guard)};
  }

  /**
   * @brief Perform a range scan in backward order with given keys.
   *
   * @param begin_key A tuple of a begin key, its length, and its openness
   * (true=closed).
   * @param end_key A tuple of an end key, its length, and its openness
   * (true=closed).
   * @return An iterator for accessing scanned records in backward order.
   * @throws std::invalid_argument If the length of a given key is invalid.
   * @note The iterator reads each logical node as a snapshot when it reaches
   * the node, and it prevents GC from releasing nodes until it is destroyed.
   */
  [[nodiscard]]
  auto
  ScanBackward(  //
      const ScanKey& begin_key = std::nullopt,
      const ScanKey& end_key = std::nullopt)
  {
    VerifyScanKeys(begin_key, end_key);
    auto guard = gc_->CreateEpochGuard();

    const DeltaRec* head{};
    std::vector<PageID> stack{};
    if (end_key) {
      const auto& [key, key_len, closed] = *end_key;
      SiblingMoves moves{};
      SearchNode<kForRead>(stack, key, closed, moves);
      head = GetHeadForRead(key, closed, stack, moves);
    } else {
      head = SearchRightmostLeaf(stack);
    }

    constexpr bool kBackward = false;
    return Iterator<kBackward>{this, head, end_key, begin_key, std::move(guard), std::move(stack)};
  }

  /*##########################################################################*
   * Public write APIs
   *##########################################################################*/

  /**
   * @brief Write (i.e., put) a given key/payload pair.
   *
   * @param key A target key.
   * @param key_len The length of a target key.
   * @param payload A target payload.
   * @param pay_len The length of a target payload.
   * @param merger A function for merging payloads when the key exists (ignored
   * if nullptr).
   * @throws std::invalid_argument If the key/payload length is invalid.
   * @note This function is the same as `Upsert` because a delta-chain must be
   * traversed to compute the usage of a node regardless of uniqueness checks.
   */
  void
  Write(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      Merger<Payload, Payload> merger = nullptr)
  {
    Upsert(key, key_len, payload, pay_len, nullptr, merger);
  }

  /**
   * @brief Insert or update a given key/payload pair.
   *
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload.
   * @param[in] pay_len The length of a target payload.
   * @param[out] old A buffer for storing a previous payload (ignored if
   * nullptr).
   * @param[in] merger A function for merging payloads when the key exists
   * (ignored if nullptr).
   * @retval true If the key exists (i.e., the record is updated).
   * @retval false Otherwise (i.e., the record is inserted).
   * @throws std::invalid_argument If the key/payload length is invalid.
   * @note `merger` may be called multiple times due to retries, so it must not
   * have side effects.
   */
  auto
  Upsert(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr,
      Merger<Payload, Payload> merger = nullptr)  //
      -> bool
  {
    component::VerifyKeyLength<Key>(key_len);
    component::VerifyPayloadLength<Payload>(pay_len);
    const auto guard = gc_->CreateEpochGuard();

    PayloadBuf buf;  // a payload is needed to compute the difference in usage
    auto* cur = old ? old : &buf;
    const void* src = GetSrcAddr(payload);
    const auto rec_len = key_len + pay_len + kMetaSize;
    auto* write_d = new (AllocDelta(DeltaRec::GetDeltaSize(key_len, pay_len)))
        DeltaRec{DeltaType::kInsert, key, key_len, src, pay_len};
    DeltaRec* merged_d = nullptr;

    std::vector<PageID> stack{};
    SiblingMoves moves{};
    SearchNode(stack, key, kClosed, moves);
    while (true) {
      auto [head, rc, is_lowest] = GetHeadWithKeyCheck(key, stack, moves, cur);
      const auto found = rc == ReturnCode::kRecordFound;
      auto* delta = write_d;
      int64_t diff{};
      if (!found) {
        write_d->SetDeltaType(DeltaType::kInsert);
        diff = static_cast<int64_t>(is_lowest ? pay_len : rec_len);
      } else if (!merger) {
        write_d->SetDeltaType(DeltaType::kModify);
        diff = static_cast<int64_t>(pay_len) - cur->len;
      } else {
        PayloadBuf merged;
        const auto len = merger(AsPayload(*cur), cur->len,                         //
                                static_cast<const WOPtr<Payload>*>(src), pay_len,  //
                                AsPayload(merged));
        assert(len <= kMaxPayLen);
        if (merged_d) {
          FreeDelta(merged_d);
        }
        merged_d = new (AllocDelta(DeltaRec::GetDeltaSize(key_len, len)))
            DeltaRec{DeltaType::kModify, key, key_len, &(merged.data[0]), len};
        delta = merged_d;
        diff = static_cast<int64_t>(len) - cur->len;
      }

      delta->SetLowKey(is_lowest);
      delta->SetNext(head, diff, found ? 0 : 1);
      if (mapping_table_->CAS(stack.back(), head, delta)) [[likely]] {
        auto* unused = (delta == write_d) ? merged_d : write_d;
        if (unused) {
          FreeDelta(unused);
        }
        if (delta->NeedConsolidation(delta_threshold_, max_usage_)) {
          TrySMOs<LeafNode>(delta, stack);
        }
        return found;
      }
    }
  }

  /**
   * @brief Insert a given key/payload pair.
   *
   * This function performs a uniqueness check on its processing. If the given
   * key does not exist in this tree, this function inserts a target payload
   * into this tree. If the given key exists in this tree, this function does
   * nothing and returns false.
   *
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload.
   * @param[in] pay_len The length of a target payload.
   * @param[out] old A buffer for storing an existing payload (ignored if
   * nullptr).
   * @retval true If a new record is inserted.
   * @retval false If the key exists.
   * @throws std::invalid_argument If the key/payload length is invalid.
   */
  auto
  Insert(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    component::VerifyKeyLength<Key>(key_len);
    component::VerifyPayloadLength<Payload>(pay_len);
    const auto guard = gc_->CreateEpochGuard();

    const auto rec_len = key_len + pay_len + kMetaSize;
    auto* insert_d = new (AllocDelta(DeltaRec::GetDeltaSize(key_len, pay_len)))
        DeltaRec{DeltaType::kInsert, key, key_len, GetSrcAddr(payload), pay_len};

    std::vector<PageID> stack{};
    SiblingMoves moves{};
    SearchNode(stack, key, kClosed, moves);
    while (true) {
      auto [head, rc, is_lowest] = GetHeadWithKeyCheck(key, stack, moves, old);
      if (rc == ReturnCode::kRecordFound) {
        FreeDelta(insert_d);
        return false;
      }

      insert_d->SetLowKey(is_lowest);
      insert_d->SetNext(head, static_cast<int64_t>(is_lowest ? pay_len : rec_len), 1);
      if (mapping_table_->CAS(stack.back(), head, insert_d)) [[likely]] {
        if (insert_d->NeedConsolidation(delta_threshold_, max_usage_)) {
          TrySMOs<LeafNode>(insert_d, stack);
        }
        return true;
      }
    }
  }

  /**
   * @brief Update the record corresponding to a given key with a given payload
   * or delta.
   *
   * @tparam T A class of a given payload or delta (`Payload` or `Delta`).
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload or delta.
   * @param[in] pay_len The length of a target payload or delta.
   * @param[out] old A buffer for storing a previous payload (ignored if
   * nullptr).
   * @param[in] merger A function for merging payloads (ignored if nullptr).
   * @retval true If the key exists (i.e., the record is updated).
   * @retval false Otherwise.
   * @throws std::invalid_argument If the key/payload length is invalid.
   * @note A delta (i.e., `T` is not `Payload`) requires `merger`. `merger` may
   * be called multiple times due to retries, so it must not have side effects.
   */
  template <class T = Payload>
  auto
  Update(  //
      const Key& key,
      const size_t key_len,
      const std::type_identity_t<T>& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr,
      Merger<Payload, T> merger = nullptr)  //
      -> bool
  {
    static_assert(                                               //
        std::is_same_v<T, Payload> || std::is_same_v<T, Delta>,  //
        "The update API requires the pre-defined Payload or Delta types.");
    component::VerifyKeyLength<Key>(key_len);
    component::VerifyPayloadLength<T>(pay_len);
    const auto guard = gc_->CreateEpochGuard();

    PayloadBuf buf;  // a payload is needed to compute the difference in usage
    auto* cur = old ? old : &buf;
    const void* src = GetSrcAddr(payload);
    auto len = pay_len;
    DeltaRec* modify_d = nullptr;
    if (!merger) {
      assert((std::is_same_v<T, Payload>));  // a delta requires a merger
      modify_d = new (AllocDelta(DeltaRec::GetDeltaSize(key_len, len)))
          DeltaRec{DeltaType::kModify, key, key_len, src, len};
    }

    std::vector<PageID> stack{};
    SiblingMoves moves{};
    SearchNode(stack, key, kClosed, moves);
    while (true) {
      auto [head, rc, is_lowest] = GetHeadWithKeyCheck(key, stack, moves, cur);
      if (rc == ReturnCode::kRecordNotFound) {
        if (modify_d) {
          FreeDelta(modify_d);
        }
        return false;
      }

      if (merger) {
        PayloadBuf merged;
        len = merger(AsPayload(*cur), cur->len,                   //
                     static_cast<const WOPtr<T>*>(src), pay_len,  //
                     AsPayload(merged));
        assert(len <= kMaxPayLen);
        if (modify_d) {
          FreeDelta(modify_d);
        }
        modify_d = new (AllocDelta(DeltaRec::GetDeltaSize(key_len, len)))
            DeltaRec{DeltaType::kModify, key, key_len, &(merged.data[0]), len};
      }

      const auto diff = static_cast<int64_t>(len - cur->len);
      modify_d->SetLowKey(is_lowest);
      modify_d->SetNext(head, diff, 0);
      if (mapping_table_->CAS(stack.back(), head, modify_d)) [[likely]] {
        if (modify_d->NeedConsolidation(delta_threshold_, max_usage_)) {
          TrySMOs<LeafNode>(modify_d, stack);
        }
        return true;
      }
    }
  }

  /**
   * @brief Delete the record corresponding to a given key from this tree.
   *
   * This function performs a uniqueness check on its processing. If the given
   * key exists in this tree, this function deletes it. If the given key does
   * not exist in this tree, this function does nothing and returns false.
   *
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[out] old A buffer for storing a deleted payload (ignored if
   * nullptr).
   * @retval true If the record is deleted.
   * @retval false If the key does not exist.
   * @throws std::invalid_argument If the key length is invalid.
   */
  auto
  Delete(  //
      const Key& key,
      const size_t key_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    component::VerifyKeyLength<Key>(key_len);
    const auto guard = gc_->CreateEpochGuard();

    auto* delete_d = new (AllocDelta(DeltaRec::GetDeltaSize(key_len, 0))) DeltaRec{key, key_len};
    PayloadBuf buf;  // a payload is needed to compute the length of a deleted record
    auto* out = old ? old : &buf;

    std::vector<PageID> stack{};
    SiblingMoves moves{};
    SearchNode(stack, key, kClosed, moves);
    while (true) {
      auto [head, rc, is_lowest] = GetHeadWithKeyCheck(key, stack, moves, out);
      if (rc == ReturnCode::kRecordNotFound) {
        FreeDelta(delete_d);
        return false;
      }

      const auto del_len = is_lowest ? out->len : key_len + out->len + kMetaSize;
      delete_d->SetLowKey(is_lowest);
      delete_d->SetNext(head, -static_cast<int64_t>(del_len), -1);
      if (mapping_table_->CAS(stack.back(), head, delete_d)) [[likely]] {
        if (delete_d->NeedConsolidation(delta_threshold_, max_usage_)
            || delete_d->GetLiveRecordCount() == 0) {  // try merging an empty node
          TrySMOs<LeafNode>(delete_d, stack);
        }
        return true;
      }
    }
  }

  /*##########################################################################*
   * Public bulkload API
   *##########################################################################*/

  /**
   * @brief Bulkload specified key/payload pairs.
   *
   * This function loads the given entries into this index, assuming that the
   * entries are given as a vector of key/payload pairs (or the tuples
   * key/payload/key-length for variable-length keys). Keys in the entries must
   * be unique and sorted.
   *
   * @tparam Entry A container of a key/payload pair.
   * @param entries The vector of entries to be bulkloaded.
   * @param thread_num The number of threads used for bulk loading.
   * @param leaf_fill The ratio of records to the capacity of leaf nodes.
   * @param inner_fill The ratio of records to the capacity of inner nodes.
   * @throws std::invalid_argument If the fill factors are invalid, or the
   * entries have invalid key/payload lengths or are not sorted without
   * duplicates.
   * @throws std::logic_error If this index is not empty.
   * @note This function must not be called concurrently with other APIs. For
   * variable-length payloads, each entry must be a tuple of a key, a payload,
   * the length of the key, and the length of the payload. If an exception is
   * thrown, this index remains empty and the nodes constructed so far are
   * released.
   * @note The capacity of nodes excludes the space for a header and a highest
   * key, and each node has at least two records regardless of the fill
   * factors.
   */
  template <class Entry>
  void
  Bulkload(  //
      const std::vector<Entry>& entries,
      const size_t thread_num = 1,
      const double leaf_fill = kDefaultLeafFillFactor,
      const double inner_fill = kDefaultInnerFillFactor)
  {
    static_assert(  //
        !IsVarLenData<Payload>() || std::tuple_size_v<Entry> == 4,
        "Bulkload entries for variable-length payloads must include their lengths.");
    VerifyFillFactor(leaf_fill);
    VerifyFillFactor(inner_fill);
    if (entries.empty()) return;
    VerifyEmptiness();

    // construct nodes owned by `owner` until they are linked to this tree
    const auto rec_num = entries.size();
    auto [level, nodes, owner] =
        (thread_num <= 1 || rec_num < thread_num)
            ? BulkloadWithSingleThread<Entry>(entries.cbegin(), rec_num, leaf_fill, inner_fill)
            : BulkloadWithMultiThreads<Entry>(entries, thread_num, leaf_fill, inner_fill);

    // create upper levels until a root node is created
    while (nodes.size() > 1) {
      nodes = ConstructSingleLevel<InnerNode, NodeEntry>(  //
          nodes.cbegin(), nodes.size(), level++, inner_fill, owner);
    }
    owner.pids.clear();  // the constructed nodes are linked to this tree below
    const auto new_pid = std::get<1>(nodes.front());
    NodeHeader::RemoveLeftmostKeys(new_pid, *mapping_table_);

    // set a new root and release the old one
    const auto old_pid = root_.exchange(new_pid, kRelease);
    AddToGC(mapping_table_->template Load<Header>(old_pid));
    mapping_table_->Store(old_pid, nullptr);
    mapping_table_->DeletePageID(old_pid);
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @retval 1st: The actual usage of this index.
   * @retval 2nd: The allocated memory amount for this index.
   * @note A standalone Bw-tree includes the usage of its mapping table, whereas
   * a Bw-tree with a shared mapping table does not.
   */
  [[nodiscard]]
  auto
  MemoryUsage() const  //
      -> std::pair<size_t, size_t>
  {
    size_t total_used{};
    size_t total_alloc{};
    const auto usage = MemoryUsageDetailed();
    for (const auto& [used, allocated] : usage) {
      total_used += used;
      total_alloc += allocated;
    }
    if (is_standalone_) {
      const auto [used, allocated] = mapping_table_->GetMemoryUsage();
      total_used += used;
      total_alloc += allocated;
    }
    return {total_used, total_alloc};
  }

  /**
   * @return The memory usage of each level.
   * @retval 1st: The actual usage of this index.
   * @retval 2nd: The allocated memory amount for this index.
   * @note The usage of a logical node includes its delta records and base
   * nodes (including the ones merged by merge-delta records). If other threads
   * are performing SMOs, the memory usage may be inconsistent.
   */
  [[nodiscard]]
  auto
  MemoryUsageDetailed() const  //
      -> std::vector<std::pair<size_t, size_t>>
  {
    const auto guard = gc_->CreateEpochGuard();

    std::vector<std::pair<size_t, size_t>> usage{};
    for (auto pid = root_.load(kAcquire); true;) {
      const auto leftmost_pid = pid;
      auto& [used, allocated] = usage.emplace_back();

      // add the memory usage of the current level
      do {
        const auto [node_used, node_alloc, next_pid] = CollectNodeUsage(pid);
        used += node_used;
        allocated += node_alloc;
        pid = next_pid;
      } while (pid != component::kNullPtr);

      // go to the next level (the leftmost node is never removed)
      const auto* head = mapping_table_->template Load<DeltaRec>(leftmost_pid);
      if (head->GetLevel() == 0) break;
      pid = static_cast<const InnerNode*>(DeltaChain::GetBaseNode(head))->GetLeftmostChild();
    }
    std::reverse(usage.begin(), usage.end());  // align the indexes with levels

    return usage;
  }

  /*##########################################################################*
   * Public type definitions
   *##########################################################################*/

  template <bool kForward>
  class Iterator
  {
    /*########################################################################*
     * Internal types
     *########################################################################*/

    /// @brief A base node and the range of its records to be scanned.
    struct BaseRange;

   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr Iterator() = default;

    /**
     * @brief Construct a new iterator object.
     *
     * @param index A source index structure.
     * @param head The head of a leaf node to begin scanning.
     * @param start_key An optional key to start scanning.
     * @param end_key An optional key to finish scanning.
     * @param guard A guard instance to prevent nodes from being released.
     * @param stack A stack of traversed nodes (used only in backward scans).
     */
    Iterator(  //
        BwTree* index,
        const DeltaRec* head,
        const ScanKey& start_key,
        ScanKey end_key,
        EpochGuard guard,
        std::vector<PageID> stack = {})
        : index_{index}
        , end_key_{std::move(end_key)}
        , guard_{std::move(guard)}
        , stack_{std::move(stack)}
        , has_record_{true}
    {
      Initialize(head, start_key);
      ++(*this);  // fetch the first record
    }

    Iterator(  //
        Iterator&& obj) noexcept
        : index_{obj.index_}
        , end_key_{std::move(obj.end_key_)}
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
      std::memcpy(&key_[0], &(obj.key_[0]), kMaxKeySize);
      std::memcpy(&payload_[0], &(obj.payload_[0]), kMaxPaySize);
    }

    auto
    operator=(                    //
        Iterator&& rhs) noexcept  //
        -> Iterator&
    {
      index_ = rhs.index_;
      end_key_ = std::move(rhs.end_key_);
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

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Destroy the iterator object.
     *
     */
    ~Iterator() = default;

    /*########################################################################*
     * Public operators for iterators
     *########################################################################*/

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
          head = index_->SiblingScan(high_node->template GetNext<PageID>(), GetSearchKey());
        } else {
          const auto* low_node = static_cast<const LeafNode*>(nodes_.back());
          key_len_ = low_node->CopyLowKeyTo(&key_[0]);
          head = index_->SiblingScanReverse(GetSearchKey(), stack_);
          closed = kOpen;
        }
        Initialize(head, std::make_tuple(GetSearchKey(), key_len_, closed));
      }
    }

    /*########################################################################*
     * Public getters
     *########################################################################*/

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
    /*########################################################################*
     * Internal constants
     *########################################################################*/

    /// @brief The maximum length of keys.
    static constexpr size_t kMaxKeySize = IsVarLenData<Key>() ? kMaxVarKeySize : sizeof(Key);

    /// @brief The maximum length of payloads.
    static constexpr size_t kMaxPaySize =
        IsVarLenData<Payload>() ? kMaxVarPaySize : sizeof(Payload);

    /// @brief A comparator for keys.
    static constexpr Comp kLess{};

    /*########################################################################*
     * Internal utilities
     *########################################################################*/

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
        const ScanKey& start_key)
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
      ScanKey low_key = start_key;
      ScanKey high_key = is_end_ ? end_key_ : std::nullopt;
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
          base.begin = SearchBasePos(node, key, !closed);
        }
        if (high_key) {
          const auto& [key, key_len, closed] = *high_key;
          base.end = SearchBasePos(node, key, closed);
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
        const bool include_eq)  //
        -> size_t
    {
      const auto [rc, pos] = node->SearchRecord(key);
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

    /*########################################################################*
     * Internal class definitions
     *########################################################################*/

    struct BaseRange {
      /// @brief A base node in a logical node.
      const LeafNode* node{};

      /// @brief The begin position of the remaining records.
      size_t begin{};

      /// @brief The end position of the remaining records.
      size_t end{};
    };

    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief A source index structure.
    BwTree* index_{};

    /// @brief The key to finish scanning (i.e., the begin key for backward
    /// scans).
    ScanKey end_key_{};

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

  class Builder
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    Builder() = default;

    Builder(const Builder&) = default;
    Builder(Builder&&) noexcept = default;

    auto operator=(const Builder&) -> Builder& = default;
    auto operator=(Builder&&) noexcept -> Builder& = default;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~Builder() = default;

    /*########################################################################*
     * Public utilities
     *########################################################################*/

    /**
     * @brief Construct a Bw-tree with the set parameters.
     *
     * @return A constructed Bw-tree.
     * @throws std::invalid_argument If the set parameters are invalid.
     * @note If a mapping table is set, the Bw-tree uses its page size and
     * garbage collector instead of the set ones.
     */
    [[nodiscard]]
    auto
    Build() const  //
        -> std::unique_ptr<BwTree>
    {
      if (mapping_table_) {
        return std::make_unique<BwTree>(  //
            mapping_table_, delta_threshold_, min_node_size_, max_merged_size_, helping_wait_time_);
      }
      return std::make_unique<BwTree>(               //
          page_size_, gc_interval_, gc_thread_num_,  //
          delta_threshold_, min_node_size_, max_merged_size_, helping_wait_time_);
    }

    /*########################################################################*
     * Public setters
     *########################################################################*/

    /**
     * @param page_size The page size for each node.
     * @return Oneself.
     * @note This value is ignored if a mapping table is set.
     */
    auto
    SetPageSize(                          //
        const size_t page_size) noexcept  //
        -> Builder&
    {
      page_size_ = page_size;
      return *this;
    }

    /**
     * @param gc_interval_ms The interval of garbage collection [ms].
     * @return Oneself.
     * @note This value is ignored if a mapping table is set.
     */
    auto
    SetGCInterval(                             //
        const size_t gc_interval_ms) noexcept  //
        -> Builder&
    {
      gc_interval_ = gc_interval_ms;
      return *this;
    }

    /**
     * @param gc_thread_num The number of threads for garbage collection.
     * @return Oneself.
     * @note This value is ignored if a mapping table is set.
     */
    auto
    SetGCThreadNum(                           //
        const size_t gc_thread_num) noexcept  //
        -> Builder&
    {
      gc_thread_num_ = gc_thread_num;
      return *this;
    }

    /**
     * @param delta_threshold The number of delta records for invoking
     * consolidation.
     * @return Oneself.
     */
    auto
    SetDeltaRecordThreshold(                    //
        const size_t delta_threshold) noexcept  //
        -> Builder&
    {
      delta_threshold_ = delta_threshold;
      return *this;
    }

    /**
     * @param min_node_size The size threshold for invoking a merge-operation.
     * @return Oneself.
     */
    auto
    SetMinNodeSize(                           //
        const size_t min_node_size) noexcept  //
        -> Builder&
    {
      min_node_size_ = min_node_size;
      return *this;
    }

    /**
     * @param max_merged_size The maximum size of merged nodes.
     * @return Oneself.
     */
    auto
    SetMaxMergedSize(                           //
        const size_t max_merged_size) noexcept  //
        -> Builder&
    {
      max_merged_size_ = max_merged_size;
      return *this;
    }

    /**
     * @param helping_wait_us The time for waiting for other threads before
     * helping their SMOs [us].
     * @return Oneself.
     */
    auto
    SetHelpingWaitTime(                         //
        const size_t helping_wait_us) noexcept  //
        -> Builder&
    {
      helping_wait_time_ = helping_wait_us;
      return *this;
    }

    /**
     * @param mapping_table A mapping table shared with other indexes.
     * @return Oneself.
     * @note A set mapping table takes priority over the page size and the
     * parameters of garbage collection.
     */
    auto
    SetMappingTable(                                           //
        std::shared_ptr<MappingTable> mapping_table) noexcept  //
        -> Builder&
    {
      mapping_table_ = std::move(mapping_table);
      return *this;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The page size for each node.
    size_t page_size_{kDefaultPageSize};

    /// @brief The interval of garbage collection [ms].
    size_t gc_interval_{kDefaultGCTime};

    /// @brief The number of threads for garbage collection.
    size_t gc_thread_num_{kDefaultGCThreadNum};

    /// @brief The number of delta records for invoking consolidation (the
    /// default value is computed from the page size if not set).
    std::optional<size_t> delta_threshold_{};

    /// @brief The size threshold for invoking a merge-operation (the default
    /// value is computed from the page size if not set).
    std::optional<size_t> min_node_size_{};

    /// @brief The maximum size of merged nodes (the default value is computed
    /// from the page size if not set).
    std::optional<size_t> max_merged_size_{};

    /// @brief The time for waiting for other threads before helping their SMOs
    /// [us].
    size_t helping_wait_time_{kDefaultHelpingWaitTime};

    /// @brief A mapping table shared with other indexes (if set).
    std::shared_ptr<MappingTable> mapping_table_{};
  };

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /**
   * @brief A struct for owning nodes constructed by bulkloading.
   *
   * The owned nodes are released when an instance is destroyed (e.g., by an
   * exception) unless their page IDs are cleared before destruction.
   */
  struct BulkNodes;

  /// @brief The height, top-level nodes, and owner of a constructed tree.
  using BulkResult = std::tuple<size_t, std::vector<NodeEntry>, BulkNodes>;

  /**
   * @brief A struct for freeing a retained delta-record page when a thread
   * exits.
   *
   */
  struct DeltaPageCleaner;

  /**
   * @brief A struct for counting horizontal moves via side links in a search.
   *
   * If a search moves horizontally more than `kMaxSiblingMoves` times, it
   * traverses the tree from the root again only once (e.g., because
   * index-entries of split nodes have not been inserted yet).
   */
  struct SiblingMoves;

  /**
   * @brief An internal enum for distinguishing a partial SMO status.
   *
   */
  enum SMOsRC {
    /// @brief Only consolidation is needed.
    kConsolidate,

    /// @brief Splitting is needed after consolidation.
    kTrySplit,

    /// @brief Merging is needed after consolidation.
    kTryMerge,
  };

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief An expected maximum height of a tree.
  static constexpr size_t kExpectedTreeHeight = 8;

  /// @brief A flag for allowing merging in SMOs.
  static constexpr bool kAllowMerge = true;

  /// @brief A flag for read-only searches.
  static constexpr bool kForRead = true;

  /// @brief The maximum number of horizontal moves before traversing the tree
  /// from the root again.
  static constexpr size_t kMaxSiblingMoves = 4;

  /// @brief The maximum length of keys.
  static constexpr size_t kMaxKeyLen = (IsVarLenData<Key>()) ? kMaxVarKeySize : sizeof(Key);

  /// @brief The length of payloads.
  static constexpr size_t kPayLen = sizeof(Payload);

  /// @brief The maximum length of payloads.
  static constexpr size_t kMaxPayLen = (IsVarLenData<Payload>()) ? kMaxVarPaySize : kPayLen;

  /// @brief The length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /// @brief The length of record metadata.
  static constexpr size_t kMetaSize = sizeof(component::Metadata);

  /// @brief The size of headers in bytes.
  static constexpr size_t kHeaderSize = NodeHeader::kHeaderSize;

  /// @brief The maximum size of delta records.
  static constexpr size_t kDeltaRecSize = DeltaRec::template GetMaxDeltaSize<Payload>();

  /// @brief The expected length of records in leaf nodes for bulkloading.
  static constexpr size_t kExpLeafRecLen = sizeof(Key) + sizeof(Payload) + kMetaSize;

  /// @brief The expected length of records in inner nodes for bulkloading.
  static constexpr size_t kExpInnerRecLen = sizeof(Key) + kPtrLen + kMetaSize;

  /// @brief A comparator for keys.
  static constexpr Comp kLess{};

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param buf A buffer storing a payload.
   * @return The address of the payload in a given buffer.
   */
  [[nodiscard]]
  static auto
  AsPayload(                           //
      const PayloadBuf& buf) noexcept  //
      -> const WOPtr<Payload>*
  {
    return reinterpret_cast<const WOPtr<Payload>*>(&(buf.data[0]));
  }

  /**
   * @param buf A buffer for storing a payload.
   * @return The address of the payload region in a given buffer.
   */
  [[nodiscard]]
  static auto
  AsPayload(                     //
      PayloadBuf& buf) noexcept  //
      -> WOPtr<Payload>*
  {
    return reinterpret_cast<WOPtr<Payload>*>(&(buf.data[0]));
  }

  /**
   * @brief Create an empty root node and register it as the root.
   *
   */
  void
  CreateEmptyRoot()
  {
    auto* root_node = new (AllocNode()) LeafNode{page_size_};
    const auto root_id = mapping_table_->ReservePageID();
    mapping_table_->Store(root_id, root_node);
    root_.store(root_id, kRelaxed);
  }

  /**
   * @brief Allocate or reuse a memory region for a base node.
   *
   * @return The reserved memory page.
   */
  [[nodiscard]]
  auto
  AllocNode()  //
      -> void*
  {
    auto* page = gc_->GetPageIfPossible(page_size_);
    if (!page) {
      page = ::operator new(page_size_, GetAlignValOnVirtualPages(page_size_));
    }
    return page;
  }

  /**
   * @brief Free a memory region for a base node.
   *
   * @param page A page to be freed.
   */
  void
  FreeNode(  //
      void* page) const noexcept
  {
    ::operator delete(page, GetAlignValOnVirtualPages(page_size_));
  }

  /**
   * @brief Allocate or reuse a memory region for a delta record.
   *
   * @param size The size of a delta record.
   * @return The reserved memory page.
   * @note For fixed-length keys/payloads, this function always reserves the
   * maximum size of delta records to reuse them.
   */
  [[nodiscard]]
  auto
  AllocDelta(                              //
      [[maybe_unused]] const size_t size)  //
      -> void*
  {
    if constexpr (DeltaPage::kReusePages) {
      // reuse delta records only for fixed-length keys/payloads
      assert(size <= kDeltaRecSize);
      if (tls_delta_page_) [[unlikely]] {
        return std::exchange(tls_delta_page_, nullptr);
      }
      auto* page = gc_->template GetPageIfPossible<DeltaPage>();
      if (page) return page;
      return ::dbgroup::memory::Allocate<DeltaPage>(kDeltaRecSize);
    } else {
      return ::dbgroup::memory::Allocate<DeltaPage>(size);
    }
  }

  /**
   * @brief Free a memory region for an unused (i.e., not installed) delta
   * record.
   *
   * For fixed-length keys/payloads, this function retains the region for the
   * next delta record in this thread.
   *
   * @param page A memory region to be freed.
   * @note The retained region is freed when this thread exits. Its cleaner is
   * registered here, so `AllocDelta` accesses the retained region without any
   * initialization guard.
   */
  void
  FreeDelta(  //
      void* page) noexcept
  {
    if constexpr (DeltaPage::kReusePages) {
      [[maybe_unused]] thread_local const DeltaPageCleaner cleaner{};

      ::dbgroup::memory::Release<DeltaPage>(tls_delta_page_);
      tls_delta_page_ = page;
    } else {
      ::dbgroup::memory::Release<DeltaPage>(page);
    }
  }

  /**
   * @brief Add a given delta-chain to GC targets.
   *
   * If a given delta-chain has multiple delta records and base nodes, this
   * function adds all of them to GC. This function must be called after the
   * delta-chain is replaced with a consolidated node.
   *
   * @param head The head pointer of a target delta-chain.
   */
  void
  AddToGC(  //
      const Header* head)
  {
    const auto* garbage = head;
    while (garbage->GetDeltaType() != DeltaType::kNotDelta) {
      const auto* rec = static_cast<const DeltaRec*>(garbage);
      gc_->template AddGarbage<DeltaPage>(rec);
      if (rec->GetDeltaType() == DeltaType::kMerge) {  // delete the merged sibling node
        gc_->AddGarbage(rec->template GetPayload<const Header*>(), page_size_);
      } else if (rec->IsIndexDelete()) {  // the parent no longer routes keys to it
        MarkIndexEntryConsolidated(rec);
      }

      garbage = rec->GetNext();
      if (!garbage) return;
    }

    gc_->AddGarbage(garbage, page_size_);
  }

  /**
   * @brief Record that the index-delete delta of a removed node has been
   * consolidated.
   *
   * If the merge-operation of the removed node has been committed, this
   * function releases the node.
   *
   * @param delete_d A consolidated index-delete delta.
   * @note If the merge-operation has been aborted, the removed node has been
   * (or will be) restored, and so this function does nothing.
   */
  void
  MarkIndexEntryConsolidated(  //
      const DeltaRec* delete_d)
  {
    const auto pid = delete_d->GetRemovedPID();
    const auto* remove_d = mapping_table_->template Load<DeltaRec>(pid);
    if (remove_d->GetDeltaType() != DeltaType::kRemoveNode
        || remove_d->GetMergeID() != delete_d->GetMergeID()) {
      return;  // the node has been restored by aborting merging
    }
    if (remove_d->MarkEntryConsolidated()) {
      FreeRemovedNode(pid);
    }
  }

  /**
   * @brief Free a removed node and its page ID via garbage collection.
   *
   * @param pid The page ID of a removed node.
   * @note The consolidated node under the remove-node delta is held by the
   * merge delta in its left sibling, and so this function only frees the
   * remove-node delta.
   */
  void
  FreeRemovedNode(  //
      const PageID pid)
  {
    const auto* remove_d = mapping_table_->template Load<DeltaRec>(pid);
    assert(remove_d->GetDeltaType() == DeltaType::kRemoveNode);
    gc_->template AddGarbage<DeltaPage>(remove_d);
    mapping_table_->DeletePageID(pid);
  }

  /**
   * @brief Release the node removed by a given index-delete delta immediately.
   *
   * @param delete_d An index-delete delta.
   * @note This function is used in the destructor, and so it does not use
   * garbage collection. The consolidated node under the remove-node delta is
   * released by the merge delta in its left sibling.
   * @note If the merge-operation has been aborted, the removed node has been
   * restored, and so this function does nothing.
   */
  void
  ReleaseRemovedNode(  //
      const DeltaRec* delete_d)
  {
    const auto pid = delete_d->GetRemovedPID();
    auto* remove_d = mapping_table_->template Load<DeltaRec>(pid);
    if (!remove_d                                              //
        || remove_d->GetDeltaType() != DeltaType::kRemoveNode  //
        || remove_d->GetMergeID() != delete_d->GetMergeID()    //
        || !remove_d->IsMergeCommitted()) {
      return;
    }
    ::dbgroup::memory::Release<DeltaPage>(remove_d);
    mapping_table_->Store(pid, nullptr);
    if (!is_standalone_) {
      mapping_table_->DeletePageID(pid);
    }
  }

  /**
   * @brief Restore a removed node whose merge-operation has been aborted.
   *
   * @param pid The page ID of a removed node.
   * @param remove_d The remove-node delta of the node.
   * @note Only one thread succeeds in restoring the node, so this function can
   * be called by multiple threads.
   */
  void
  RestoreRemovedNode(  //
      const PageID pid,
      const DeltaRec* remove_d)
  {
    if (mapping_table_->CASStrong(pid, remove_d, remove_d->GetNext())) {
      gc_->template AddGarbage<DeltaPage>(remove_d);
    }
  }

  /**
   * @brief Collect the memory usage of a logical node.
   *
   * @param pid The page ID of a target logical node.
   * @retval 1st: The actual usage in bytes.
   * @retval 2nd: The allocated memory amount (i.e., reserved memory) in bytes.
   * @retval 3rd: The page ID of the right sibling node (`kNullPtr` for the
   * rightmost node).
   */
  [[nodiscard]]
  auto
  CollectNodeUsage(                     //
      const PageID pid) const noexcept  //
      -> std::tuple<size_t, size_t, PageID>
  {
    size_t actual_usage = 0;
    size_t virtual_usage = 0;
    const NodeHeader* high_node = nullptr;
    auto add_base = [&](const Header* page) {
      const auto* node = static_cast<const NodeHeader*>(page);
      actual_usage += kHeaderSize + node->GetUsage();
      virtual_usage += page_size_;
      if (!high_node) {
        high_node = node;  // the first base node has the highest key
      }
    };

    const auto* page = mapping_table_->template Load<Header>(pid);
    for (; page->GetDeltaType() != DeltaType::kNotDelta; page = page->GetNext()) {
      const auto* rec = static_cast<const DeltaRec*>(page);
      const auto size = rec->GetSize();
      actual_usage += size;
      virtual_usage += DeltaPage::kReusePages ? kDeltaRecSize : size;
      if (rec->GetDeltaType() == DeltaType::kMerge) {
        add_base(rec->template GetPayload<const Header*>());
      }
    }
    add_base(page);

    const auto next_pid = (high_node->GetHighKeyLen() > 0) ? high_node->template GetNext<PageID>()
                                                           : component::kNullPtr;
    return {actual_usage, virtual_usage, next_pid};
  }

  /*##########################################################################*
   * Internal read/write utilities
   *##########################################################################*/

  /**
   * @brief Search a node in a given level that may have a target key.
   *
   * If a given stack is empty, this function searches a target node from the
   * root. Otherwise, this function resumes searching from the top node in the
   * stack.
   *
   * @tparam kReadOnly A flag for read-only searches, which neither wait for
   * nor help other threads.
   * @param[in,out] stack A stack of traversed nodes.
   * @param[in] key A search key.
   * @param[in] closed A flag for indicating closed/open-interval.
   * @param[in,out] moves The horizontal moves of this search.
   * @param[in] level The level of a target node.
   * @retval true If the top node in the stack is in the target level.
   * @retval false If this tree does not have the target level (the stack is
   * empty).
   */
  template <bool kReadOnly = false>
  auto
  SearchNode(  //
      std::vector<PageID>& stack,
      const Key& key,
      const bool closed,
      SiblingMoves& moves,
      const size_t level = 0)  //
      -> bool
  {
    stack.reserve(kExpectedTreeHeight);
    while (true) {
      if (stack.empty()) {
        const auto root_pid = root_.load(kRelaxed);
        if (mapping_table_->template Load<Header>(root_pid)->GetLevel() < level) return false;
        stack.emplace_back(root_pid);
      }

      const auto cur_level = mapping_table_->template Load<Header>(stack.back())->GetLevel();
      if (cur_level == level) return true;
      if (cur_level < level) {  // the tree structure has been modified
        stack.clear();
        continue;
      }
      SearchChild<kReadOnly>(key, closed, stack, moves);
    }
  }

  /**
   * @brief Search a child node of the top node in a given stack.
   *
   * If the top node has been removed by other SMOs, this function resumes
   * searching from its left sibling node. If the top node is merging its right
   * sibling and the key is in the right sibling, this function waits for
   * merging by retrying (and aborts the merging after a deadline). Read-only
   * searches read the right sibling instead of waiting.
   *
   * @tparam kReadOnly A flag for read-only searches, which neither wait for
   * nor help other threads.
   * @param key A search key.
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @note A logically deleted index-entry redirects this search to the left
   * node that has merged the removed node.
   * @note If this search moves horizontally too many times, this function
   * clears the stack to traverse the tree from the root again.
   */
  template <bool kReadOnly>
  void
  SearchChild(  //
      const Key& key,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)
  {
    const auto* head = mapping_table_->template Load<DeltaRec>(stack.back());
    for (uintptr_t out_ptr{}; true;) {
      const auto rc = DeltaChain::SearchChildNode(head, key, closed, out_ptr);
      if (rc == ReturnCode::kKeyIsInSibling) [[unlikely]] {
        if constexpr (kReadOnly) {
          head = MoveToSiblingForRead(out_ptr, &key, closed, stack, moves);
          if (stack.empty()) return;  // traverse the tree from the root again
          if (!head) {
            head = mapping_table_->template Load<DeltaRec>(stack.back());
          }
        } else {
          if (MoveToSibling(out_ptr, &key, closed, stack, moves)) return;
          head = mapping_table_->template Load<DeltaRec>(stack.back());
        }
        continue;
      }

      if (rc == ReturnCode::kRecordFound) {
        const auto* entry_d = reinterpret_cast<const DeltaRec*>(out_ptr);
        stack.emplace_back(entry_d->template GetPayload<PageID>());
      } else {  // reach a base node
        const auto* node = reinterpret_cast<const InnerNode*>(out_ptr);
        stack.emplace_back(node->GetChild(node->SearchChild(key, closed)));
      }
      return;
    }
  }

  /**
   * @brief Move a search to a sibling node.
   *
   * @param pid The page ID of a node to be searched next.
   * @param key A search key (`nullptr` for searching the rightmost node).
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @retval true If the search should traverse the tree from the root again
   * (the stack is cleared).
   * @retval false Otherwise.
   * @note Retrying the same node (i.e., waiting for merging) and restoring a
   * removed node are not counted as horizontal moves.
   */
  auto
  MoveToSibling(  //
      const PageID pid,
      const Key* key,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> bool
  {
    const auto cur_pid = stack.back();
    if (pid == cur_pid) {  // the node is merging its right sibling
      WaitForMerging(cur_pid);
      return false;
    }

    const auto* head = mapping_table_->template Load<DeltaRec>(cur_pid);
    if (head->GetDeltaType() == DeltaType::kRemoveNode  //
        && head->template GetPayload<PageID>() == pid   //
        && IsMergeAborted(cur_pid, head, key, closed)) {
      RestoreRemovedNode(cur_pid, head);
      return false;  // retry the restored node
    }

    return MoveTo(pid, stack, moves);
  }

  /**
   * @brief Move a read-only search to a sibling node without waiting for or
   * helping other threads.
   *
   * @param pid The page ID of a node to be searched next.
   * @param key A search key (`nullptr` for searching the rightmost node).
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @return A consolidated node to be read instead of the top node in the
   * stack (`nullptr` if the search has moved to the sibling node or the stack
   * has been cleared to traverse the tree from the root again).
   * @note While a node is reserved for merging or its merging has been aborted
   * without restoring the right sibling, writes for the right sibling wait, and
   * so the consolidated node under the remove-node delta is the latest version
   * of the right sibling.
   */
  auto
  MoveToSiblingForRead(  //
      const PageID pid,
      const Key* key,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> const DeltaRec*
  {
    const auto cur_pid = stack.back();
    const auto* head = mapping_table_->template Load<DeltaRec>(cur_pid);
    auto next_pid = pid;
    if (pid == cur_pid) {  // the node is merging its right sibling
      const auto* reserve_d = DeltaChain::GetReservation(head);
      if (!reserve_d) return nullptr;  // merging has been completed or aborted

      // read the right sibling directly instead of waiting for merging
      next_pid = reserve_d->template GetNext<const NodeHeader*>()->template GetNext<PageID>();
      const auto* r_head = mapping_table_->template Load<DeltaRec>(next_pid);
      if (r_head->GetDeltaType() == DeltaType::kRemoveNode
          && r_head->template GetPayload<PageID>() == cur_pid) {
        return r_head->GetNext();
      }
    } else if (head->GetDeltaType() == DeltaType::kRemoveNode  //
               && head->template GetPayload<PageID>() == pid   //
               && IsMergeAborted(cur_pid, head, key, closed)) {
      return head->GetNext();  // read the removed node without restoring it
    }

    MoveTo(next_pid, stack, moves);
    return nullptr;
  }

  /**
   * @brief Move a search to a given node and count the horizontal move.
   *
   * @param pid The page ID of a node to be searched next.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @retval true If the search should traverse the tree from the root again
   * (the stack is cleared).
   * @retval false Otherwise.
   */
  static auto
  MoveTo(  //
      const PageID pid,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> bool
  {
    moves.AddMove();
    if (moves.NeedTraverseFromRoot()) {
      moves.traversed_from_root = true;  // traverse from the root only once
      stack.clear();
      return true;
    }
    stack.back() = pid;
    return false;
  }

  /**
   * @brief Wait for a merging thread and abort its merging after a deadline.
   *
   * @param pid The page ID of a node reserved for merging.
   * @note Only one of the waiting threads aborts the merging in each waiting
   * time, and the others wait again.
   */
  void
  WaitForMerging(  //
      const PageID pid)
  {
    const auto* reserve_d =
        DeltaChain::GetReservation(mapping_table_->template Load<DeltaRec>(pid));
    if (!reserve_d) return;

    const auto is_resolved = [&]() -> bool {
      const auto* head = mapping_table_->template Load<DeltaRec>(pid);
      return DeltaChain::GetReservation(head) != reserve_d;
    };
    while (true) {
      auto count = reserve_d->GetHelpCount();
      const auto deadline = Clock::now() + helping_wait_time_;
      ::dbgroup::lock::SpinWithYield(
          [&]() -> bool { return is_resolved() || Clock::now() >= deadline; });
      if (is_resolved()) return;
      if (reserve_d->TryAcquireHelp(count)) break;  // otherwise, another thread is helping
    }
    TryAbortMerge(pid, reserve_d);  // the merging thread may be stalled
  }

  /**
   * @brief Check whether the merge-operation of a removed node has been
   * aborted.
   *
   * This function follows side links for a given key from the left node of
   * the removed node. Since no side link points to a node whose merging has
   * been committed, reaching the removed node means that merging has been
   * aborted.
   *
   * @param r_pid The page ID of a removed node.
   * @param remove_d The remove-node delta of the node.
   * @param key A search key (`nullptr` for searching the rightmost node).
   * @param closed A flag for indicating closed/open-interval.
   * @retval true If merging has been aborted.
   * @retval false If merging has been committed, it is in progress, or this
   * function gives up following side links.
   */
  auto
  IsMergeAborted(  //
      const PageID r_pid,
      const DeltaRec* remove_d,
      const Key* key,
      const bool closed)  //
      -> bool
  {
    auto pid = remove_d->template GetPayload<PageID>();
    for (size_t i = 0; i <= kMaxSiblingMoves; ++i) {
      const auto* head = mapping_table_->template Load<DeltaRec>(pid);
      uintptr_t out_ptr{};
      const auto rc = key ? DeltaChain::Validate(head, *key, closed, out_ptr)
                          : DeltaChain::SearchRightmost(head, out_ptr);
      if (rc != ReturnCode::kKeyIsInSibling || out_ptr == pid) return false;
      if (out_ptr == r_pid) return true;
      pid = out_ptr;
    }
    return false;  // the caller will check the removed node again
  }

  /**
   * @brief Search a record with a given key in a leaf node and copy its
   * payload.
   *
   * @param[in] key A search key.
   * @param[in,out] stack A stack of traversed nodes.
   * @param[in,out] moves The horizontal moves of this search.
   * @param[out] out A buffer for storing a read payload (ignored if nullptr).
   * @retval true If the key exists.
   * @retval false Otherwise.
   */
  auto
  ReadPayload(  //
      const Key& key,
      std::vector<PageID>& stack,
      SiblingMoves& moves,
      PayloadBuf* const out)  //
      -> bool
  {
    const auto* head = mapping_table_->template Load<DeltaRec>(stack.back());
    for (uintptr_t out_ptr{}; true;) {
      switch (DeltaChain::SearchRecord(head, key, out_ptr)) {
        case ReturnCode::kRecordFound: {
          if (out) {
            const auto* delta = reinterpret_cast<const DeltaRec*>(out_ptr);
            out->len = static_cast<uint32_t>(delta->CopyPayload(out->data));
          }
          return true;
        }
        case ReturnCode::kRecordNotFound: {
          return false;
        }
        [[unlikely]] case ReturnCode::kKeyIsInSibling: {
          head = MoveToSiblingForRead(out_ptr, &key, kClosed, stack, moves);
          if (!head) {
            if (stack.empty()) {
              SearchNode<kForRead>(stack, key, kClosed, moves);
            }
            head = mapping_table_->template Load<DeltaRec>(stack.back());
          }
          continue;
        }
        case ReturnCode::kReachBaseNode:
        case ReturnCode::kReachMergedNode:
        default: {
          const auto* node = reinterpret_cast<const LeafNode*>(out_ptr);
          const auto [rc, pos] = node->SearchRecord(key);
          if (rc != ReturnCode::kRecordFound) return false;
          if (out) {
            out->len = static_cast<uint32_t>(node->CopyPayload(pos, out->data));
          }
          return true;
        }
      }
    }
  }

  /**
   * @brief Get the head pointer of a logical node and check key existence.
   *
   * @param[in] key A search key.
   * @param[in,out] stack A stack of traversed nodes.
   * @param[in,out] moves The horizontal moves of this search.
   * @param[out] out A buffer for storing an existing payload (ignored if
   * nullptr).
   * @return A tuple of the head of this logical node, the existence of the key
   * (`kRecordFound` or `kRecordNotFound`), and whether the key is the lowest
   * key of this logical node (i.e., the key remains as a logically deleted
   * record even if deleted).
   */
  auto
  GetHeadWithKeyCheck(  //
      const Key& key,
      std::vector<PageID>& stack,
      SiblingMoves& moves,
      PayloadBuf* const out = nullptr)  //
      -> std::tuple<const DeltaRec*, ReturnCode, bool>
  {
    for (uintptr_t out_ptr{}; true;) {
      const auto* head = LoadValidHead(stack);
      auto rc = DeltaChain::SearchRecord(head, key, out_ptr);
      auto is_lowest = false;
      switch (rc) {
        case ReturnCode::kRecordFound: {
          const auto* delta = reinterpret_cast<const DeltaRec*>(out_ptr);
          if (out) {
            out->len = static_cast<uint32_t>(delta->CopyPayload(out->data));
          }
          is_lowest = delta->IsLowKey();
          break;
        }
        case ReturnCode::kRecordNotFound: {
          is_lowest = reinterpret_cast<const DeltaRec*>(out_ptr)->IsLowKey();
          break;
        }
        [[unlikely]] case ReturnCode::kKeyIsInSibling: {
          if (MoveToSibling(out_ptr, &key, kClosed, stack, moves)) {
            SearchNode(stack, key, kClosed, moves);
          }
          continue;
        }
        case ReturnCode::kReachBaseNode:
        case ReturnCode::kReachMergedNode:
        default: {
          const auto* node = reinterpret_cast<const LeafNode*>(out_ptr);
          const auto is_bottom = rc == ReturnCode::kReachBaseNode;
          size_t pos{};
          std::tie(rc, pos) = node->SearchRecord(key);
          if (rc == ReturnCode::kRecordFound && out) {
            out->len = static_cast<uint32_t>(node->CopyPayload(pos, out->data));
          }
          is_lowest = is_bottom && pos == 0 && !node->IsLeftmost();
          break;
        }
      }
      return {head, rc, is_lowest};
    }
  }

  /**
   * @brief Get the head pointer of a logical node.
   *
   * @param key A search key.
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @return The head of this logical node.
   */
  auto
  GetHead(  //
      const Key& key,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> const DeltaRec*
  {
    for (uintptr_t out_ptr{}; true;) {
      const auto* head = LoadValidHead(stack);
      if (DeltaChain::Validate(head, key, closed, out_ptr) != ReturnCode::kKeyIsInSibling)
          [[likely]] {
        return head;
      }
      if (MoveToSibling(out_ptr, &key, closed, stack, moves)) {
        SearchNode(stack, key, closed, moves, head->GetLevel());
      }
    }
  }

  /**
   * @brief Get the head pointer of a logical node for reading it.
   *
   * Unlike `GetHead`, this function neither waits for nor helps other threads,
   * and so it may return a frozen delta chain or a consolidated node under a
   * remove-node delta.
   *
   * @param key A search key.
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @return The head of this logical node.
   */
  auto
  GetHeadForRead(  //
      const Key& key,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> const DeltaRec*
  {
    const auto* head = mapping_table_->template Load<DeltaRec>(stack.back());
    for (uintptr_t out_ptr{}; true;) {
      if (DeltaChain::Validate(head, key, closed, out_ptr) != ReturnCode::kKeyIsInSibling)
          [[likely]] {
        return head;
      }
      const auto level = head->GetLevel();
      head = MoveToSiblingForRead(out_ptr, &key, closed, stack, moves);
      if (!head) {
        if (stack.empty()) {
          SearchNode<kForRead>(stack, key, closed, moves, level);
        }
        head = mapping_table_->template Load<DeltaRec>(stack.back());
      }
    }
  }

  /**
   * @brief Load a head of a delta chain in the top node of a given stack.
   *
   * If the node is frozen by other SMOs, this function waits for them until a
   * deadline and then helps their consolidation or splitting.
   *
   * @param stack A stack of traversed nodes.
   * @return A head of a delta chain.
   * @note Only one of the waiting threads helps the SMOs in each waiting time,
   * and the others wait again.
   */
  auto
  LoadValidHead(                         //
      const std::vector<PageID>& stack)  //
      -> const DeltaRec*
  {
    const auto pid = stack.back();
    const DeltaRec* head = nullptr;
    const auto is_valid = [&]() -> bool {
      head = mapping_table_->template Load<DeltaRec>(pid);
      return !head->NeedWaitSMOs(max_usage_);
    };
    if (is_valid()) [[likely]] {
      return head;
    }

    while (true) {
      // a reserve-merge delta identifies a stalled merging that freezes the node
      const auto* frozen = head;
      const auto* reserve_d = DeltaChain::GetReservation(frozen);
      const auto* target = reserve_d ? reserve_d : frozen;
      auto count = target->GetHelpCount();
      const auto deadline = Clock::now() + helping_wait_time_;
      ::dbgroup::lock::SpinWithYield(
          [&]() -> bool { return is_valid() || head != frozen || Clock::now() >= deadline; });
      if (!head->NeedWaitSMOs(max_usage_)) return head;
      if (head != frozen) continue;                  // wait for the new frozen chain
      if (!target->TryAcquireHelp(count)) continue;  // another thread is helping

      // the deadline has passed, so help the SMOs of other threads
      if (reserve_d) {
        TryAbortMerge(pid, reserve_d);  // the merging thread may be stalled
        if (is_valid()) return head;    // then consolidate the aborted node
      }
      auto help_stack = stack;
      if (head->GetLevel() == 0) {
        TrySMOs<LeafNode>(head, help_stack, !kAllowMerge);
      } else {
        TrySMOs<InnerNode>(head, help_stack, !kAllowMerge);
      }
      if (is_valid()) return head;
    }
  }

  /*##########################################################################*
   * Internal scan utilities
   *##########################################################################*/

  /**
   * @brief Search the leftmost leaf node in this tree.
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
    auto pid = root_.load(kRelaxed);
    while (true) {
      const auto* head = mapping_table_->template Load<DeltaRec>(pid);
      if (head->GetLevel() == 0) return pid;
      pid = static_cast<const InnerNode*>(DeltaChain::GetBaseNode(head))->GetLeftmostChild();
    }
  }

  /**
   * @brief Search the rightmost leaf node in this tree.
   *
   * @param[out] stack A stack of traversed nodes.
   * @return The head of the rightmost leaf node.
   */
  auto
  SearchRightmostLeaf(             //
      std::vector<PageID>& stack)  //
      -> const DeltaRec*
  {
    stack.reserve(kExpectedTreeHeight);
    stack.emplace_back(root_.load(kRelaxed));
    SiblingMoves moves{};
    const auto* head = mapping_table_->template Load<DeltaRec>(stack.back());
    for (uintptr_t out_ptr{}; true;) {
      const auto is_leaf = head->GetLevel() == 0;
      const auto rc = DeltaChain::SearchRightmost(head, out_ptr);
      if (rc == ReturnCode::kKeyIsInSibling) [[unlikely]] {
        head = MoveToSiblingForRead(out_ptr, nullptr, kClosed, stack, moves);
        if (!head) {
          if (stack.empty()) {
            stack.emplace_back(root_.load(kRelaxed));
          }
          head = mapping_table_->template Load<DeltaRec>(stack.back());
        }
        continue;
      }

      if (rc == ReturnCode::kRecordFound) {
        const auto* entry_d = reinterpret_cast<const DeltaRec*>(out_ptr);
        stack.emplace_back(entry_d->template GetPayload<PageID>());
      } else {  // reach a base node
        if (is_leaf) return head;
        const auto* node = reinterpret_cast<const InnerNode*>(out_ptr);
        stack.emplace_back(node->GetChild(node->GetRecordCount() - 1));
      }
      head = mapping_table_->template Load<DeltaRec>(stack.back());
    }
  }

  /**
   * @brief Get the head of a sibling node for continuing a scan.
   *
   * @param pid The page ID of a sibling node.
   * @param key A begin key (i.e., the highest key of the previous node).
   * @return The head of a logical node that includes the begin key.
   * @note If the sibling node has been merged into its left sibling, this
   * function returns the head of the left one.
   */
  auto
  SiblingScan(  //
      const PageID pid,
      const Key& key)  //
      -> const DeltaRec*
  {
    std::vector<PageID> stack{pid};
    SiblingMoves moves{};
    return GetHeadForRead(key, kClosed, stack, moves);
  }

  /**
   * @brief Get the head of the previous leaf node for continuing a backward
   * scan.
   *
   * @param[in] key An end key (i.e., the lowest key of the current node).
   * @param[in,out] stack A stack of traversed nodes.
   * @return The head of a logical node that includes keys just less than the
   * end key.
   * @note This function resumes searching from the lowest ancestor whose key
   * range includes keys less than the end key.
   */
  auto
  SiblingScanReverse(  //
      const Key& key,
      std::vector<PageID>& stack)  //
      -> const DeltaRec*
  {
    stack.pop_back();  // the current leaf node
    while (!stack.empty()) {
      const auto* head = mapping_table_->template Load<DeltaRec>(stack.back());
      if (head->GetDeltaType() == DeltaType::kRemoveNode) {
        // the node has been merged, so check its left sibling
        stack.back() = head->template GetPayload<PageID>();
        continue;
      }

      // the lowest key of a logical node is in its bottom base node
      const auto* node = static_cast<const InnerNode*>(DeltaChain::GetBaseNode(head));
      if (node->IsLeftmost() || kLess(node->GetLowKey(), key)) break;
      stack.pop_back();
    }

    SiblingMoves moves{};
    SearchNode<kForRead>(stack, key, kOpen, moves);
    return GetHeadForRead(key, kOpen, stack, moves);
  }

  /*##########################################################################*
   * Internal SMO utilities
   *##########################################################################*/

  /**
   * @brief Try consolidation of a given node.
   *
   * This function will perform splitting/merging if needed.
   *
   * @tparam NodeT A class of target nodes.
   * @param head A head delta record of a target delta chain.
   * @param stack A stack of traversed nodes.
   * @param allow_merge A flag for allowing merging (false for helping other
   * threads).
   */
  template <class NodeT>
  void
  TrySMOs(  //
      const DeltaRec* head,
      std::vector<PageID>& stack,
      const bool allow_merge = kAllowMerge)
  {
    NodeT* new_node = nullptr;
    NodeT* r_node = nullptr;

    const auto pid = stack.back();
    if (head != mapping_table_->template Load<DeltaRec>(pid)) return;
    if (DeltaChain::IsReserved(head)) return;  // the merging thread will consolidate this node

    const auto rc = TryConsolidate(head, new_node, r_node);
    if (rc == kTrySplit) {
      Split(head, new_node, r_node, stack);
      return;
    }
    if (rc == kTryMerge && allow_merge) {
      TryMerge(head, new_node, stack);
      return;  // the pages have been removed in `TryMerge`
    }

    if (!mapping_table_->CASStrong(pid, head, new_node)) [[unlikely]] {
      FreeNode(new_node);
      return;
    }
    AddToGC(head);
  }

  /**
   * @brief Consolidate a given node.
   *
   * @tparam NodeT A class of target nodes.
   * @param[in] head The head pointer of a target node.
   * @param[out] new_node A consolidated node (or a split-left node).
   * @param[out] r_node A split-right node if splitting is needed.
   * @return The status of a consolidation result.
   */
  template <class NodeT>
  auto
  TryConsolidate(  //
      const DeltaRec* head,
      NodeT*& new_node,
      NodeT*& r_node)  //
      -> SMOsRC
  {
    thread_local std::vector<const Header*> nodes{};
    nodes.reserve(delta_threshold_);
    nodes.clear();
    std::array<Record, kMaxDeltaRecordNum> records;

    const auto rec_num = DeltaChain::Sort(head, records, nodes);
    const auto usage = head->GetUsage();
    const auto do_split = usage > max_usage_;
    Consolidate(new_node, r_node, nodes, records, rec_num, do_split);

    if (do_split) return kTrySplit;
    if ((kHeaderSize + usage < min_node_size_ || new_node->IsAlmostEmpty())
        && new_node->GetHighKeyLen() > 0) {
      return kTryMerge;
    }
    return kConsolidate;
  }

  /**
   * @brief Consolidate given nodes and delta records.
   *
   * @tparam NodeT A class of nodes to be consolidated.
   * @param[out] new_node A consolidated node (or a split-left node).
   * @param[out] r_node A split-right node if splitting is needed.
   * @param[in] nodes The set of base nodes to be consolidated.
   * @param[in] arr Insert/modify/delete-delta records.
   * @param[in] new_rec_num The number of delta records.
   * @param[in] do_split A flag for splitting a node.
   */
  template <class NodeT>
  void
  Consolidate(  //
      NodeT*& new_node,
      NodeT*& r_node,
      const std::vector<const Header*>& nodes,
      const std::array<Record, kMaxDeltaRecordNum>& arr,
      const size_t new_rec_num,
      const bool do_split)
  {
    constexpr auto kLeftmost = true;
    const auto* low_node = static_cast<const NodeT*>(nodes.back());
    const auto* high_node = static_cast<const NodeT*>(nodes.front());
    const auto level = low_node->GetLevel();

    auto* node_t = new (AllocNode()) NodeT{page_size_, low_node->IsLeftmost(), level};
    NodeT* r_node_t = nullptr;
    if (do_split) {
      r_node_t = new (AllocNode()) NodeT{page_size_, !kLeftmost, level};
      r_node_t->CopyHighKeyFrom(high_node);
      node_t->ReserveHighKey();  // a separator key is determined after splitting
    } else {
      node_t->CopyHighKeyFrom(high_node);
    }
    new_node = node_t;
    r_node = r_node_t;

    // copy the lowest key (a null key for leftmost inner nodes) even if deleted
    size_t i = 0;
    size_t j = 0;
    if (!low_node->IsLeftmost()) {
      assert(low_node->GetRecordCount() > 0);
      if (j < new_rec_num && !kLess(low_node->GetKey(0), arr[j].key)) {
        NodeT::CopyLowestKeyFromDelta(node_t, arr[j++].ptr);
      } else {
        NodeT::CopyLowestKeyFromBase(node_t, low_node);
      }
      ++i;
    } else if (level > 0) {
      NodeT::CopyLowestKeyFromBase(node_t, low_node);
      ++i;
    }

    // perform merge-sort to consolidate a node (deleted records are removed)
    for (int64_t k = nodes.size() - 1; k >= 0; --k, i = 0) {
      const auto* node = static_cast<const NodeT*>(nodes[k]);
      const auto node_rec_num = node->GetRecordCount();
      for (; i < node_rec_num; ++i) {
        const auto node_key = node->GetKey(i);
        for (; j < new_rec_num && kLess(arr[j].key, node_key); ++j) {
          NodeT::CopyRecordFrom(node_t, arr[j].ptr, r_node_t);
        }

        // check a new record is updated one
        if (j < new_rec_num && !kLess(node_key, arr[j].key)) {
          NodeT::CopyRecordFrom(node_t, arr[j++].ptr, r_node_t);
        } else {
          NodeT::CopyRecordFrom(node_t, node, i, r_node_t);
        }
      }
    }

    for (; j < new_rec_num; ++j) {  // copy remaining new records
      NodeT::CopyRecordFrom(node_t, arr[j].ptr, r_node_t);
    }

    if (do_split) {  // the lowest key of the split-right node is a separator key
      new_node->CopyHighKeyFromLowKeyOf(r_node);
    }
  }

  /**
   * @brief Try splitting a target node.
   *
   * @tparam NodeT A class of split nodes.
   * @param head The head of a frozen delta chain to be split.
   * @param l_node A split-left node to be updated.
   * @param r_node A split-right node to be inserted to this tree.
   * @param stack A stack of traversed nodes.
   * @note Only the thread that succeeds in installing the split nodes inserts
   * the index-entry of the split-right node into the parent.
   */
  template <class NodeT>
  void
  Split(  //
      const DeltaRec* head,
      NodeT* l_node,
      NodeT* r_node,
      std::vector<PageID>& stack)
  {
    const auto r_pid = mapping_table_->ReservePageID();
    mapping_table_->Store(r_pid, r_node);
    l_node->SetNext(r_pid);
    const auto l_pid = stack.back();
    if (!mapping_table_->CASStrong(l_pid, head, l_node)) [[unlikely]] {
      // other threads have split the node, so release the unused one
      mapping_table_->Store(r_pid, nullptr);
      mapping_table_->DeletePageID(r_pid);
      FreeNode(l_node);
      FreeNode(r_node);
      return;
    }
    AddToGC(head);
    stack.pop_back();  // remove the split child node to modify its parent node
    InsertIndexEntry(r_node, r_pid, l_pid, stack);
  }

  /**
   * @brief Insert the index-entry of a given node into its parent.
   *
   * @param node A node whose key range is used for the index-entry.
   * @param pid The page ID of the node.
   * @param l_pid The page ID of the left sibling of the node (used for
   * splitting the root).
   * @param stack A stack of traversed nodes (its top is the parent or one of
   * its ancestors).
   */
  void
  InsertIndexEntry(  //
      const NodeHeader* node,
      const PageID pid,
      const PageID l_pid,
      std::vector<PageID>& stack)
  {
    auto* entry_d = new (AllocDelta(DeltaRec::GetDeltaSize(node)))  //
        DeltaRec{DeltaType::kInsert, node, pid};
    const auto key_len = node->GetLowKeyLen();
    const auto rec_len = key_len + kPtrLen + kMetaSize;
    const auto level = node->GetLevel() + 1;

    // copy the separator key because helping other threads while searching the
    // parent may overwrite thread-local buffers for variable-length keys
    const auto key = component::DeepCopy<Key>(node->GetLowKey(), key_len);
    SiblingMoves moves{};
    while (true) {
      if (!SearchNode(stack, key, kClosed, moves, level)) [[unlikely]] {  // split the root
        if (!TryRootSplit(entry_d, l_pid)) continue;
        FreeDelta(entry_d);
        break;
      }

      const auto* parent_head = GetHead(key, kClosed, stack, moves);
      entry_d->SetNext(parent_head, rec_len, 1);
      if (!mapping_table_->CAS(stack.back(), parent_head, entry_d)) [[unlikely]] {
        continue;  // the top of the stack is still in the parent level
      }

      if (entry_d->NeedConsolidation(delta_threshold_, max_usage_)) {
        TrySMOs<InnerNode>(entry_d, stack);
      }
      break;
    }

    if constexpr (IsVarLenData<Key>()) {
      ::dbgroup::memory::Release<KeyWOPtr>(key);
    }
  }

  /**
   * @brief Perform splitting a root node.
   *
   * @param entry_d An insert-entry delta record.
   * @param old_pid A logical node ID of an old root node.
   * @retval true If splitting succeeds.
   * @retval false Otherwise.
   */
  auto
  TryRootSplit(  //
      const DeltaRec* entry_d,
      const PageID old_pid)  //
      -> bool
  {
    if (root_.load(kRelaxed) != old_pid) return false;

    auto* new_root = new (AllocNode()) InnerNode{entry_d, old_pid, page_size_};
    const auto new_pid = mapping_table_->ReservePageID();
    mapping_table_->Store(new_pid, new_root);
    auto expected = old_pid;
    if (root_.compare_exchange_strong(expected, new_pid, kRelease, kRelaxed)) return true;

    // other threads have split the root node, so release the unused one
    mapping_table_->Store(new_pid, nullptr);
    mapping_table_->DeletePageID(new_pid);
    FreeNode(new_root);
    return false;
  }

  /**
   * @brief Try merging the right sibling of a given node.
   *
   * @tparam NodeT A class of target nodes.
   * @param head The head of the left node.
   * @param l_node A consolidated left node.
   * @param stack A stack of traversed nodes.
   */
  template <class NodeT>
  void
  TryMerge(  //
      const DeltaRec* head,
      NodeT* l_node,
      std::vector<PageID>& stack)
  {
    const auto l_pid = stack.back();
    const auto r_pid = l_node->template GetNext<PageID>();
    const auto* r_head = mapping_table_->template Load<DeltaRec>(r_pid);
    NodeT* sib_node = nullptr;
    const auto* reserve_d = TryReserveMerge(head, l_node, l_pid, r_head, sib_node);
    if (!reserve_d) return;

    // prevent other threads from modifying the right sibling
    const auto level = sib_node->GetLevel();
    const auto merge_id = merge_counter_.fetch_add(1, kRelaxed);
    auto* remove_d = new (AllocDelta(DeltaRec::GetRemoveNodeSize()))  //
        DeltaRec{level, l_pid, merge_id};
    remove_d->SetNext(sib_node, 0, 0);
    if (!mapping_table_->CASStrong(r_pid, r_head, remove_d)) [[unlikely]] {
      FreeNode(sib_node);
      FreeDelta(remove_d);
      AbortMerge<NodeT>(reserve_d, stack);
      return;
    }
    AddToGC(r_head);

    // other threads may have aborted merging before removing the right sibling
    if (DeltaChain::GetReservation(mapping_table_->template Load<DeltaRec>(l_pid)) != reserve_d) {
      RestoreRemovedNode(r_pid, remove_d);
      return;
    }

    // delete the index-entry before merging
    auto l_stack = stack;  // keep the stack for the left node
    stack.pop_back();      // remove the left node to modify its parent node
    auto p_stack = stack;  // keep the stack for inserting the index-entry again
    if (!TryDeleteIndexEntry(sib_node, r_pid, l_pid, merge_id, stack)) {
      // restore the right sibling and abort merging
      RestoreRemovedNode(r_pid, remove_d);
      AbortMerge<NodeT>(reserve_d, l_stack);
      return;
    }

    // complete merging (the usage of the sibling node has been already added)
    const auto* merge_d = TryCommitMerge(l_pid, reserve_d, sib_node);
    if (!merge_d) {
      // other threads have aborted merging, so insert the deleted index-entry
      RestoreRemovedNode(r_pid, remove_d);
      InsertIndexEntry(sib_node, r_pid, l_pid, p_stack);
      return;
    }
    if (remove_d->MarkMergeCommitted()) {  // the parent has been consolidated
      FreeRemovedNode(r_pid);
    }
    if (merge_d->NeedConsolidation(delta_threshold_, max_usage_)) {
      TrySMOs<NodeT>(merge_d, l_stack);
    }
  }

  /**
   * @brief Try reserving the left node for merging its right sibling.
   *
   * @tparam NodeT A class of target nodes.
   * @param[in] head The head of the left node.
   * @param[in] l_node A consolidated left node.
   * @param[in] l_pid The page ID of the left node.
   * @param[in] r_head The head of the right sibling.
   * @param[out] sib_node A consolidated right sibling to be merged.
   * @return The installed reserve-merge delta (`nullptr` if merging is
   * impossible or other threads have modified the left node).
   * @note If merging is impossible, this function only installs the
   * consolidated left node.
   * @note If the left node has no live records (leaf nodes) or only one child
   * (inner nodes), this function reserves merging regardless of
   * `max_merged_size_` as long as the merged node does not need splitting.
   */
  template <class NodeT>
  auto
  TryReserveMerge(  //
      const DeltaRec* head,
      NodeT* l_node,
      const PageID l_pid,
      const DeltaRec* r_head,
      NodeT*& sib_node)  //
      -> const DeltaRec*
  {
    const size_t max_size = l_node->IsAlmostEmpty() ? page_size_ : max_merged_size_;
    if (r_head->GetDeltaType() != DeltaType::kRemoveNode && !DeltaChain::IsReserved(r_head)
        && kHeaderSize + l_node->GetUsage() + r_head->GetUsage() <= max_size) {
      NodeT* no_split = nullptr;  // the sibling node is sufficiently small
      [[maybe_unused]] const auto rc = TryConsolidate(r_head, sib_node, no_split);
      assert(rc != kTrySplit);
    }

    if (!sib_node) {  // merging is impossible, so only install the consolidated node
      if (mapping_table_->CASStrong(l_pid, head, l_node)) {
        AddToGC(head);
      } else {
        FreeNode(l_node);
      }
      return nullptr;
    }

    // install the consolidated left node with reserving merging
    const auto diff = static_cast<int64_t>(sib_node->GetNodeDiff());
    const auto live_diff = static_cast<int64_t>(sib_node->GetLiveRecordCount());
    auto* reserve_d = new (AllocDelta(DeltaRec::GetDeltaSize()))  //
        DeltaRec{DeltaType::kReserveMerge, l_node->GetLevel(), l_pid};
    reserve_d->SetNext(l_node, diff, live_diff);
    if (!mapping_table_->CASStrong(l_pid, head, reserve_d)) [[unlikely]] {
      FreeNode(l_node);
      FreeNode(sib_node);
      FreeDelta(reserve_d);
      return nullptr;
    }
    AddToGC(head);
    return reserve_d;
  }

  /**
   * @brief Try completing merging by installing a merge delta into a reserved
   * node.
   *
   * @param pid The page ID of a reserved node.
   * @param reserve_d The reserve-merge delta of the merging.
   * @param merged_node The consolidated right sibling to be merged.
   * @return The installed merge delta (`nullptr` if other threads have aborted
   * the merging).
   */
  auto
  TryCommitMerge(  //
      const PageID pid,
      const DeltaRec* reserve_d,
      const NodeHeader* merged_node)  //
      -> const DeltaRec*
  {
    auto* merge_d = new (AllocDelta(DeltaRec::GetDeltaSize(merged_node)))
        DeltaRec{DeltaType::kMerge, merged_node, reinterpret_cast<uintptr_t>(merged_node)};
    while (true) {
      const auto* head = mapping_table_->template Load<DeltaRec>(pid);
      if (DeltaChain::GetReservation(head) != reserve_d) {
        FreeDelta(merge_d);
        return nullptr;
      }
      merge_d->SetNext(head, 0, 0);
      if (mapping_table_->CAS(pid, head, merge_d)) [[likely]] {
        return merge_d;
      }
    }
  }

  /**
   * @brief Try aborting merging by installing an abort-merge delta into a
   * reserved node.
   *
   * @param pid The page ID of a reserved node.
   * @param reserve_d The reserve-merge delta of the merging.
   * @return The installed abort-merge delta (`nullptr` if the merging has been
   * already completed or aborted).
   * @note Any thread can call this function to abort the merging of a stalled
   * thread.
   */
  auto
  TryAbortMerge(  //
      const PageID pid,
      const DeltaRec* reserve_d)  //
      -> const DeltaRec*
  {
    // the reserve-merge delta has added the usage of the right sibling
    const auto* l_node = reserve_d->template GetNext<const Header*>();
    const auto diff = static_cast<int64_t>(reserve_d->GetUsage() - l_node->GetUsage());
    const auto live_diff =
        static_cast<int64_t>(reserve_d->GetLiveRecordCount() - l_node->GetLiveRecordCount());

    DeltaRec* abort_d = nullptr;
    while (true) {
      const auto* head = mapping_table_->template Load<DeltaRec>(pid);
      if (DeltaChain::GetReservation(head) != reserve_d) {
        if (abort_d) {
          FreeDelta(abort_d);
        }
        return nullptr;
      }
      if (!abort_d) {
        abort_d = new (AllocDelta(DeltaRec::GetDeltaSize()))  //
            DeltaRec{DeltaType::kAbortMerge, reserve_d->GetLevel()};
      }
      abort_d->SetNext(head, -diff, -live_diff);
      if (mapping_table_->CAS(pid, head, abort_d)) [[likely]] {
        return abort_d;
      }
    }
  }

  /**
   * @brief Abort merging by installing an abort-merge delta into a reserved
   * node.
   *
   * @tparam NodeT A class of target nodes.
   * @param reserve_d The reserve-merge delta of the merging.
   * @param stack A stack of traversed nodes whose top is the reserved node.
   * @note If other threads have already aborted the merging, this function
   * does nothing.
   */
  template <class NodeT>
  void
  AbortMerge(  //
      const DeltaRec* reserve_d,
      std::vector<PageID>& stack)
  {
    const auto* abort_d = TryAbortMerge(stack.back(), reserve_d);
    if (abort_d && abort_d->NeedConsolidation(delta_threshold_, max_usage_)) {
      // merging may fail again for the same reason, so only consolidate the node
      TrySMOs<NodeT>(abort_d, stack, !kAllowMerge);
    }
  }

  /**
   * @brief Delete the index-entry of a removed node from its parent logically.
   *
   * @param removed_node A consolidated node to be removed.
   * @param removed_pid The page ID of the removed node.
   * @param merged_pid The page ID of the left node that merges the removed
   * node.
   * @param merge_id The ID of the merge-operation.
   * @param stack A stack of traversed nodes.
   * @retval true If the index-entry is deleted.
   * @retval false If the parent does not have the index-entry or it is the
   * lowest key of the parent (i.e., the removed node is leftmost in its
   * parent).
   */
  auto
  TryDeleteIndexEntry(  //
      const NodeHeader* removed_node,
      const PageID removed_pid,
      const PageID merged_pid,
      const uint64_t merge_id,
      std::vector<PageID>& stack)  //
      -> bool
  {
    auto* delete_d = new (AllocDelta(DeltaRec::GetIndexDeleteSize(removed_node)))
        DeltaRec{removed_node, merged_pid, removed_pid, merge_id};
    const auto key_len = removed_node->GetLowKeyLen();
    const auto rec_len = static_cast<int64_t>(key_len + kPtrLen + kMetaSize);
    const auto level = removed_node->GetLevel() + 1;

    // copy the deleted key because helping other threads while searching the
    // parent may overwrite thread-local buffers for variable-length keys
    const auto del_key = component::DeepCopy<Key>(removed_node->GetLowKey(), key_len);
    auto deleted = false;
    SiblingMoves moves{};
    while (SearchNode(stack, del_key, kClosed, moves, level)) {
      const auto* head = GetHead(del_key, kClosed, stack, moves);
      if (!DeltaChain::CanDeleteIndexEntry(head, del_key, removed_pid)) {
        break;
      }

      delete_d->SetNext(head, -rec_len, -1);
      if (!mapping_table_->CAS(stack.back(), head, delete_d)) [[unlikely]] {
        continue;  // the top of the stack is still in the parent level
      }

      deleted = true;
      if (delete_d->NeedConsolidation(delta_threshold_, max_usage_)
          || delete_d->GetLiveRecordCount() <= 1) {  // try merging a node with one child
        TrySMOs<InnerNode>(delete_d, stack);
      }
      break;
    }

    if (!deleted) {
      FreeDelta(delete_d);
    }
    if constexpr (IsVarLenData<Key>()) {
      ::dbgroup::memory::Release<KeyWOPtr>(del_key);
    }
    return deleted;
  }

  /*##########################################################################*
   * Internal bulkload utilities
   *##########################################################################*/

  /**
   * @brief Bulkload specified key/payload pairs with a single thread.
   *
   * Note that this function does not create a root node. The main process must
   * create a root node by using the nodes constructed by this function.
   *
   * @tparam Entry A container of a key/payload pair.
   * @param iter The begin position of target records.
   * @param n The number of entries to be bulkloaded.
   * @param leaf_fill The ratio of records to the capacity of leaf nodes.
   * @param inner_fill The ratio of records to the capacity of inner nodes.
   * @param has_prev A flag for indicating that the entry just before `iter`
   * exists (i.e., it is bulkloaded by another thread).
   * @retval 1st: The height of a constructed tree.
   * @retval 2nd: Constructed nodes in the top level.
   * @retval 3rd: The owner of all the constructed nodes.
   * @throws std::invalid_argument If the entries are invalid. In this case,
   * the nodes constructed by this function are released.
   */
  template <class Entry>
  auto
  BulkloadWithSingleThread(  //
      BulkIter<Entry> iter,
      size_t n,
      const double leaf_fill,
      const double inner_fill,
      const bool has_prev = false)  //
      -> BulkResult
  {
    BulkNodes owner{this};
    size_t level = 0;
    auto nodes = ConstructSingleLevel<LeafNode, Entry>(  //
        iter, n, level++, leaf_fill, owner, has_prev);
    while (true) {
      n = nodes.size();
      if (n < 2 * (page_size_ / kExpLeafRecLen)) break;
      nodes = ConstructSingleLevel<InnerNode, NodeEntry>(  //
          nodes.cbegin(), n, level++, inner_fill, owner);
    }
    return {level, std::move(nodes), std::move(owner)};
  }

  /**
   * @brief Bulkload specified key/payload pairs with multiple threads.
   *
   * This function divides the entries into `thread_num` partitions, constructs
   * a partial tree for each partition in parallel, and merges them. Note that
   * this function does not create a root node as `BulkloadWithSingleThread`.
   *
   * @tparam Entry A container of a key/payload pair.
   * @param entries The vector of entries to be bulkloaded.
   * @param thread_num The number of threads used for bulk loading.
   * @param leaf_fill The ratio of records to the capacity of leaf nodes.
   * @param inner_fill The ratio of records to the capacity of inner nodes.
   * @retval 1st: The height of a constructed tree.
   * @retval 2nd: Constructed nodes in the top level.
   * @retval 3rd: The owner of all the constructed nodes.
   * @throws std::invalid_argument If the entries are invalid. In this case,
   * all the constructed nodes are released after the worker threads finish.
   */
  template <class Entry>
  auto
  BulkloadWithMultiThreads(  //
      const std::vector<Entry>& entries,
      const size_t thread_num,
      const double leaf_fill,
      const double inner_fill)  //
      -> BulkResult
  {
    // the destructors of futures wait for the running worker threads
    std::vector<std::future<BulkResult>> futures{};
    futures.reserve(thread_num);
    auto iter = entries.cbegin();
    const auto rec_num = entries.size();
    for (size_t i = 0; i < thread_num; ++i) {
      const size_t n = (rec_num + i) / thread_num;
      futures.emplace_back(
          std::async(std::launch::async, [this, iter, n, leaf_fill, inner_fill, has_prev = i > 0] {
            return BulkloadWithSingleThread<Entry>(iter, n, leaf_fill, inner_fill, has_prev);
          }));
      iter += n;
    }

    std::vector<BulkResult> trees{};
    trees.reserve(thread_num);
    for (auto& future : futures) {
      trees.emplace_back(future.get());
    }
    return MergePartialTrees(std::move(trees), inner_fill);
  }

  /**
   * @brief Merge partial trees constructed by multiple threads.
   *
   * This function aligns the height of the partial trees and links their
   * border nodes in each level.
   *
   * @param trees The partial trees in key order.
   * @param inner_fill The ratio of records to the capacity of inner nodes.
   * @retval 1st: The height of a merged tree.
   * @retval 2nd: Constructed nodes in the top level.
   * @retval 3rd: The owner of all the constructed nodes.
   */
  auto
  MergePartialTrees(  //
      std::vector<BulkResult> trees,
      const double inner_fill)  //
      -> BulkResult
  {
    BulkNodes owner{this};
    size_t level = 0;
    for (auto& [p_level, p_nodes, p_owner] : trees) {
      owner.pids.insert(owner.pids.end(), p_owner.pids.begin(), p_owner.pids.end());
      p_owner.pids.clear();  // the page IDs remain in `p_owner` if insertion fails
      level = std::max(level, p_level);
    }

    size_t node_num = 0;
    for (auto& [p_level, p_nodes, p_owner] : trees) {
      while (p_level < level) {
        p_nodes = ConstructSingleLevel<InnerNode, NodeEntry>(  //
            p_nodes.cbegin(), p_nodes.size(), p_level++, inner_fill, owner);
      }
      node_num += p_nodes.size();
    }

    std::vector<NodeEntry> nodes{};
    nodes.reserve(node_num);
    for (const auto& [p_level, p_nodes, p_owner] : trees) {
      if (!nodes.empty()) {
        NodeHeader::LinkVerticalBorderNodes(  //
            std::get<1>(nodes.back()), std::get<1>(p_nodes.front()), *mapping_table_);
      }
      nodes.insert(nodes.end(), p_nodes.begin(), p_nodes.end());
    }
    return {level, std::move(nodes), std::move(owner)};
  }

  /**
   * @brief Estimate the number of nodes constructed from given entries.
   *
   * @tparam NodeT A class of nodes to be constructed.
   * @param n The number of entries to be bulkloaded.
   * @param fill_factor The ratio of records to the capacity of nodes.
   * @return The estimated number of nodes.
   * @note The estimation is exact for fixed-length keys/payloads, and it
   * assumes `sizeof(Key)` and `sizeof(Payload)` for variable-length ones.
   */
  template <class NodeT>
  [[nodiscard]]
  constexpr auto
  EstimateNodeNum(  //
      const size_t n,
      const double fill_factor) const noexcept  //
      -> size_t
  {
    constexpr auto kRecLen = std::is_same_v<NodeT, LeafNode> ? kExpLeafRecLen : kExpInnerRecLen;
    const auto capacity = static_cast<double>(page_size_ - kHeaderSize - kMaxKeyLen) * fill_factor;
    const auto rec_num =
        std::max(static_cast<size_t>(capacity) / kRecLen, NodeHeader::kMinBulkRecNum);
    return (n + rec_num - 1) / rec_num;
  }

  /**
   * @brief Construct nodes in a single level based on given entries.
   *
   * @tparam NodeT A class of nodes to be constructed.
   * @tparam Entry A container of a key/payload pair.
   * @param iter The begin position of target records.
   * @param n The number of entries to be bulkloaded.
   * @param level A target level to be constructed.
   * @param fill_factor The ratio of records to the capacity of nodes.
   * @param owner The owner of constructed nodes.
   * @param has_prev A flag for indicating that the entry just before `iter`
   * exists (only used for leaf nodes).
   * @return Constructed nodes.
   * @throws std::invalid_argument If the entries are invalid.
   * @note Since each node is stored in the mapping table and given to `owner`
   * before bulkloading, `owner` covers all the nodes even if an exception is
   * thrown.
   */
  template <class NodeT, class Entry>
  auto
  ConstructSingleLevel(  //
      BulkIter<Entry> iter,
      const size_t n,
      const size_t level,
      const double fill_factor,
      BulkNodes& owner,
      const bool has_prev = false)  //
      -> std::vector<NodeEntry>
  {
    const auto node_num = EstimateNodeNum<NodeT>(n, fill_factor);
    std::vector<NodeEntry> nodes{};
    nodes.reserve(node_num);
    owner.pids.reserve(owner.pids.size() + node_num);

    const auto iter_end = std::next(iter, n);
    NodeT* prev_node = nullptr;
    for (bool leftmost = true; iter < iter_end; leftmost = false) {
      const auto pid = mapping_table_->ReservePageID();
      owner.pids.emplace_back(pid);
      auto* node = new (AllocNode()) NodeT{page_size_, leftmost, level};
      mapping_table_->Store(pid, node);

      // the first entry is verified in bulkloading before linking nodes
      const auto first = iter;
      if constexpr (std::is_same_v<NodeT, LeafNode>) {
        node->template Bulkload<Entry>(iter, iter_end, fill_factor, has_prev || !leftmost);
      } else {
        node->template Bulkload<Entry>(iter, iter_end, fill_factor);
      }
      const auto [key, key_len] = ParseKey(*first);
      nodes.emplace_back(key, pid, key_len);
      if (prev_node) {
        prev_node->LinkSiblingNode(pid, node);
      }
      prev_node = node;
    }

    return nodes;
  }

  /*##########################################################################*
   * Internal verifiers
   *##########################################################################*/

  /**
   * @brief Verify a given page size.
   *
   * @param page_size The page size for each node.
   * @return The verified page size.
   * @throws std::invalid_argument If the page size is invalid.
   * @note This function is called in the member initializer list so that the
   * page size is verified before initializing the other members.
   */
  [[nodiscard]]
  static auto
  VerifyPageSize(              //
      const size_t page_size)  //
      -> uint32_t
  {
    if (page_size < k512 || k64Ki < page_size || !std::has_single_bit(page_size)) [[unlikely]] {
      throw std::invalid_argument{"The page size must be 512, 1024, 2048, ..., or 65536."};
    }
    if (page_size / 4 < kMaxKeyLen + kMaxPayLen) [[unlikely]] {
      throw std::invalid_argument{"The page size is too small for keys and payloads."};
    }
    return static_cast<uint32_t>(page_size);
  }

  /**
   * @brief Verify a given threshold of delta records.
   *
   * @param delta_threshold The number of delta records for invoking
   * consolidation (`std::nullopt` for the default value).
   * @param page_size The verified page size for each node.
   * @return The verified threshold, or `2 * log2(page_size / 128)` if not
   * given.
   * @throws std::invalid_argument If the threshold is not in [1,
   * `kMaxDeltaRecordNum`].
   */
  [[nodiscard]]
  static auto
  VerifyDeltaThreshold(  //
      const std::optional<size_t> delta_threshold,
      const size_t page_size)  //
      -> size_t
  {
    const size_t threshold =
        delta_threshold.value_or(2 * (2 + std::countr_zero(page_size / kMinNodePageSize)));
    if (threshold == 0 || kMaxDeltaRecordNum < threshold) [[unlikely]] {
      throw std::invalid_argument{"The threshold of delta records is out of range."};
    }
    return threshold;
  }

  /**
   * @brief Verify a given size threshold for invoking a merge-operation.
   *
   * @param min_node_size The size threshold for invoking a merge-operation
   * (`std::nullopt` for the default value).
   * @param page_size The verified page size for each node.
   * @param max_merged_size The verified maximum size of merged nodes.
   * @return The verified threshold, or `page_size / 8` (or `max_merged_size`
   * if smaller) if not given.
   * @throws std::invalid_argument If the threshold exceeds the maximum size of
   * merged nodes.
   * @note A node whose usage is between the maximum size of merged nodes and
   * the threshold would try merging on every consolidation but always fail, so
   * the threshold must not exceed the maximum size.
   */
  [[nodiscard]]
  static auto
  VerifyMinNodeSize(  //
      const std::optional<size_t> min_node_size,
      const size_t page_size,
      const size_t max_merged_size)  //
      -> size_t
  {
    if (!min_node_size) {
      const auto def_size =
          static_cast<size_t>(static_cast<double>(page_size) * kDefaultMinNodeSizeRatio);
      return std::min(def_size, max_merged_size);
    }
    if (*min_node_size > max_merged_size) [[unlikely]] {
      throw std::invalid_argument{
          "The size threshold for merging must not exceed the maximum size of merged nodes."};
    }
    return *min_node_size;
  }

  /**
   * @brief Verify a given maximum size of merged nodes.
   *
   * @param max_merged_size The maximum size of merged nodes (`std::nullopt`
   * for the default value).
   * @param page_size The verified page size for each node.
   * @return The verified maximum size, or `page_size / 2` if not given.
   * @throws std::invalid_argument If the maximum size exceeds the page size.
   */
  [[nodiscard]]
  static auto
  VerifyMaxMergedSize(  //
      const std::optional<size_t> max_merged_size,
      const size_t page_size)  //
      -> size_t
  {
    const auto max_size = max_merged_size.value_or(  //
        static_cast<size_t>(static_cast<double>(page_size) * kDefaultMaxMergedSizeRatio));
    if (max_size > page_size) [[unlikely]] {
      throw std::invalid_argument{"The maximum size of merged nodes exceeds the page size."};
    }
    return max_size;
  }

  /**
   * @brief Verify a shared mapping table.
   *
   * @param mapping_table A mapping table shared with other indexes.
   * @return The page size of the mapping table.
   * @throws std::invalid_argument If the mapping table is `nullptr`.
   * @note This function is called in the member initializer list so that the
   * mapping table is verified before initializing the other members.
   */
  [[nodiscard]]
  static auto
  VerifyMappingTable(                     //
      const MappingTable* mapping_table)  //
      -> size_t
  {
    if (!mapping_table) [[unlikely]] {
      throw std::invalid_argument{"The mapping table must not be nullptr."};
    }
    return mapping_table->GetPageSize();
  }

  /**
   * @brief Check whether given scan keys have valid lengths.
   *
   * @param begin_key A tuple of a begin key, its length, and its openness.
   * @param end_key A tuple of an end key, its length, and its openness.
   * @throws std::invalid_argument If the length of a given key is invalid.
   */
  static void
  VerifyScanKeys(  //
      const ScanKey& begin_key,
      const ScanKey& end_key)
  {
    if (begin_key) {
      component::VerifyKeyLength<Key>(std::get<1>(*begin_key));
    }
    if (end_key) {
      component::VerifyKeyLength<Key>(std::get<1>(*end_key));
    }
  }

  /**
   * @brief Check whether a given fill factor is valid for bulkloading.
   *
   * @param fill_factor The ratio of records to the capacity of nodes.
   * @throws std::invalid_argument If the fill factor is not in (0, 1] or the
   * filled usage is less than the threshold for invoking a merge-operation.
   * @note The capacity excludes the space for a header and a highest key.
   */
  void
  VerifyFillFactor(  //
      const double fill_factor) const
  {
    if (std::isnan(fill_factor) || fill_factor <= 0.0 || fill_factor > 1.0) [[unlikely]] {
      throw std::invalid_argument{"The fill factor must be in (0, 1]."};
    }
    const auto capacity = static_cast<double>(page_size_ - kHeaderSize - kMaxKeyLen);
    const auto filled_usage = static_cast<double>(kHeaderSize) + (capacity * fill_factor);
    if (filled_usage < static_cast<double>(min_node_size_)) [[unlikely]] {
      throw std::invalid_argument{"The fill factor is too small to avoid merging."};
    }
  }

  /**
   * @brief Check whether this index is empty for bulkloading.
   *
   * @throws std::logic_error If this index is not empty.
   * @note Since bulkloading replaces the root node, it would lose existing
   * records and nodes in a non-empty index.
   */
  void
  VerifyEmptiness() const
  {
    const auto* root = mapping_table_->template Load<Header>(root_.load(kAcquire));
    if (root->GetLevel() > 0 || root->GetUsage() > 0) [[unlikely]] {
      throw std::logic_error{"Bulkloading requires an empty index."};
    }
  }

  /*##########################################################################*
   * Internal class definitions
   *##########################################################################*/

  struct BulkNodes {
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    /**
     * @brief Construct a new object without any nodes.
     *
     * @param tree A Bw-tree that has constructed nodes.
     */
    explicit BulkNodes(  //
        BwTree* tree)
        : tree{tree}
    {
    }

    BulkNodes(  //
        BulkNodes&& obj) noexcept
        : tree{obj.tree}
        , pids{std::exchange(obj.pids, {})}
    {
    }

    BulkNodes(const BulkNodes&) = delete;
    auto operator=(const BulkNodes&) -> BulkNodes& = delete;
    auto operator=(BulkNodes&&) -> BulkNodes& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Destroy the object and release the owned nodes.
     *
     * Since the owned nodes are not reachable from the root, they are released
     * immediately without garbage collection.
     *
     * @note Deleting page IDs throws an exception only if memory is exhausted
     * during cleanup, so terminating is acceptable.
     */
    ~BulkNodes()  // NOLINT(bugprone-exception-escape)
    {
      for (const auto pid : pids) {
        tree->FreeNode(tree->mapping_table_->Load(pid));
        tree->mapping_table_->Store(pid, nullptr);
        tree->mapping_table_->DeletePageID(pid);
      }
    }

    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief A Bw-tree that has constructed nodes.
    BwTree* tree{};

    /// @brief The page IDs of the owned nodes.
    std::vector<PageID> pids{};
  };

  struct DeltaPageCleaner {
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr DeltaPageCleaner() = default;

    DeltaPageCleaner(const DeltaPageCleaner&) = delete;
    DeltaPageCleaner(DeltaPageCleaner&&) = delete;

    auto operator=(const DeltaPageCleaner&) -> DeltaPageCleaner& = delete;
    auto operator=(DeltaPageCleaner&&) -> DeltaPageCleaner& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Free the delta-record page retained by this thread.
     *
     */
    ~DeltaPageCleaner() { ::dbgroup::memory::Release<DeltaPage>(tls_delta_page_); }
  };

  struct SiblingMoves {
    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @brief Count a horizontal move.
     *
     */
    constexpr void
    AddMove() noexcept
    {
      ++count;
    }

    /**
     * @retval true If the search should traverse the tree from the root again.
     * @retval false Otherwise.
     */
    [[nodiscard]]
    constexpr auto
    NeedTraverseFromRoot() const noexcept  //
        -> bool
    {
      return !traversed_from_root && count > kMaxSiblingMoves;
    }

    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief The number of horizontal moves.
    size_t count{};

    /// @brief A flag for indicating that the search has traversed the tree from
    /// the root again.
    bool traversed_from_root{};
  };

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // target keys must be trivially copyable.
  static_assert(IsTriviallyCopyable<Key>());

  // target payloads must be trivially copyable.
  static_assert(IsTriviallyCopyable<Payload>());

  // garbage collectors must contain the delta pages of this tree.
  static_assert(
      GC::template HasTarget<DeltaPage>(),
      "Garbage collectors must contain the targets of Bw-trees (see `AddBwTreeTargets`).");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The page size for each node.
  const uint32_t page_size_{};

  /// @brief The number of delta records for invoking consolidation.
  const size_t delta_threshold_{};

  /// @brief The maximum size of merged nodes.
  /// @note This must be initialized before `min_node_size_` for verification.
  const size_t max_merged_size_{};

  /// @brief The size threshold for invoking a merge-operation.
  const size_t min_node_size_{};

  /// @brief The time for waiting for other threads before helping their SMOs.
  const std::chrono::microseconds helping_wait_time_{};

  /// @brief The maximum byte usage of nodes (without a header) for invoking a
  /// split-operation.
  const size_t max_usage_{page_size_ - kHeaderSize};

  /// @brief The page ID of the root node of this Bw-tree.
  std::atomic_uint64_t root_{};

  /// @brief A counter for assigning IDs to merge-operations.
  std::atomic_uint64_t merge_counter_{};

  /// @brief A table to map logical IDs with physical pointers.
  const std::shared_ptr<MappingTable> mapping_table_{};

  /// @brief A garbage collector of base nodes and delta records (owned by the
  /// mapping table).
  NodeGC* const gc_{mapping_table_->GetGC()};

  /// @brief A flag for indicating this tree exclusively owns its mapping table.
  const bool is_standalone_{};

  /// @brief A thread-local delta-record page to reuse (only for fixed-length
  /// keys/payloads).
  /// @note This is a raw pointer for accessing it without any initialization
  /// guard, and it is freed by a cleaner in `FreeDelta` when a thread exits.
  inline static thread_local void* tls_delta_page_{};  // NOLINT
};

/**
 * @brief Bw-trees for fixed-length payloads with APIs returning
 * `std::optional`.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 * @tparam GC A class of garbage collectors containing the targets of Bw-trees
 * (see `AddBwTreeTargets`).
 * @tparam Delta A class for representing delta updates.
 * @note This class is defined by inheritance instead of an alias template so
 * that it can receive pack expansions as its template arguments.
 */
template <class Key,
          class Payload,
          class Comp = ::std::less<Key>,
          class GC = AddBwTreeTargets_t<::dbgroup::memory::EpochBasedGC<>>,
          class Delta = Payload>
class BwTreeFixLen : public FixLenWrapper<BwTree<Key, Payload, Comp, GC, Delta>>
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Wrapper = FixLenWrapper<BwTree<Key, Payload, Comp, GC, Delta>>;

 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  using Wrapper::Wrapper;
};

}  // namespace dbgroup::index::bw_tree

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_BW_TREE_HPP_
