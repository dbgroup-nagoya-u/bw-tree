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
#include <cstddef>
#include <cstdint>
#include <type_traits>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A common header of pages (i.e., base nodes and delta records).
 *
 * Base nodes and delta records are stored in the same slots of a mapping table,
 * so they share this header to check their types without knowing their actual
 * classes. Note that some fields have different meanings for base nodes and
 * delta records (see each field).
 *
 * @tparam Key A target key class.
 * @tparam Comp A comparator class for keys.
 */
template <class Key, class Comp>
class PageHeader
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  PageHeader(const PageHeader&) = delete;
  PageHeader(PageHeader&&) = delete;

  auto operator=(const PageHeader&) -> PageHeader& = delete;
  auto operator=(PageHeader&&) -> PageHeader& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~PageHeader() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The level where this page is (zero for the leaf level).
   */
  [[nodiscard]]
  constexpr auto
  GetLevel() const noexcept  //
      -> size_t
  {
    return level_;
  }

  /**
   * @return The modification type of this page (`kNotDelta` for base nodes).
   */
  [[nodiscard]]
  constexpr auto
  GetDeltaType() const noexcept  //
      -> DeltaType
  {
    return static_cast<DeltaType>(delta_type_);
  }

  /**
   * @return The byte usage of the logical node (without a header) including
   * delta records.
   */
  [[nodiscard]]
  constexpr auto
  GetUsage() const noexcept  //
      -> size_t
  {
    return usage_;
  }

  /**
   * @return The number of records in a base node or delta records in a chain.
   */
  [[nodiscard]]
  constexpr auto
  GetRecordCount() const noexcept  //
      -> size_t
  {
    return rec_num_;
  }

  /**
   * @return The number of live records in a base node or the logical node
   * (delta records).
   * @note The logically deleted lowest key of a base node is not counted.
   */
  [[nodiscard]]
  constexpr auto
  GetLiveRecordCount() const noexcept  //
      -> size_t
  {
    return live_num_;
  }

  /**
   * @brief Get the next pointer of a delta record or the sibling of a base
   * node.
   *
   * @tparam T An expected class to be loaded.
   * @return The address of the next page in a delta chain (delta records) or
   * the page ID of a right sibling node (base nodes).
   */
  template <class T = const PageHeader*>
  [[nodiscard]]
  constexpr auto
  GetNext() const noexcept  //
      -> T
  {
    if constexpr (std::is_pointer_v<T>) {
      return reinterpret_cast<T>(next_);
    } else {
      return static_cast<T>(next_);
    }
  }

 protected:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The bit length for representing the number of records.
  /// @note Each record has at least nine bytes (i.e., metadata and a 1-byte
  /// key), so 13 bits are sufficient for 64KiB pages.
  static constexpr size_t kRecNumBits = 13;

  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @brief Construct a new header.
   *
   * @param level The level where this page is.
   * @param delta_type The type of this page.
   * @param usage The byte usage of a logical node (without a header).
   */
  constexpr PageHeader(  //
      const size_t level,
      const DeltaType delta_type,
      const size_t usage = 0) noexcept
      : delta_type_{static_cast<uint64_t>(delta_type)}
      , level_{static_cast<uint64_t>(level)}
      , usage_{static_cast<uint64_t>(usage)}
  {
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // the number of delta records must be represented by `rec_num_`
  static_assert(kMaxDeltaRecordNum < (1UL << kRecNumBits));

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The type of delta records (`kNotDelta` for base nodes).
  uint64_t delta_type_ : 4 {};

  /// @brief The level where this page is (zero for the leaf level).
  uint64_t level_ : 8 {};

  /// @brief The number of records in a base node or delta records in a chain.
  uint64_t rec_num_ : kRecNumBits{};

  /// @brief The number of live records in a base node or the logical node
  /// (delta records).
  uint64_t live_num_ : kRecNumBits{};

  /// @brief The byte usage of the logical node (without a header) including
  /// delta records.
  uint64_t usage_ : 26 {};

  /// @brief The next page in a delta chain (delta records) or the page ID of a
  /// right sibling node (base nodes).
  uintptr_t next_{};
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_
