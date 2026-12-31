# Bw-Tree

[![Ubuntu 26.04](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/ubuntu_26.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/ubuntu_26.yaml) [![Ubuntu 24.04](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/ubuntu_24.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/ubuntu_24.yaml) [![Ubuntu 22.04](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/ubuntu_22.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/ubuntu_22.yaml) [![macOS](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/mac.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/mac.yaml)

This repository is an open source implementation of a Bw-tree[^1] for research use. The purpose of this implementation is to reproduce a Bw-tree and measure its performance.

- [Build](#build)
    - [Prerequisites](#prerequisites)
    - [Build Options](#build-options)
    - [Build and Run Unit Tests](#build-and-run-unit-tests)
- [Usage](#usage)
    - [Linking by CMake](#linking-by-cmake)
    - [Construction](#construction)
    - [Read/Write APIs](#readwrite-apis)
- [Acknowledgments](#acknowledgments)

## Build

### Prerequisites

```bash
sudo apt update && sudo apt install -y \
  build-essential \
  cmake
```

### Build Options

#### Tuning Parameters

- `BW_TREE_MAX_VARLEN_KEY_SIZE`: The expected maximum size of a variable-length key (default `256`).
- `BW_TREE_MAX_VARLEN_PAYLOAD_SIZE`: The expected maximum size of a variable-length payload (default `256`).

#### Build Options for Unit Testing

Please refer to [index-fixtures](https://github.com/dbgroup-nagoya-u/index-fixtures?tab=readme-ov-file#build-options) for more build options.

- `BW_TREE_BUILD_TESTS`: Build unit tests for this library if `ON` (default `OFF`).

### Build and Run Unit Tests

```bash
cmake -S . -B build/release \
  -DCMAKE_BUILD_TYPE=Release \
  -DBW_TREE_BUILD_TESTS=ON
cmake --build build/release --parallel
ctest --test-dir build/release
```

## Usage

### Linking by CMake

Add this library to your build in `CMakeLists.txt`.

```bash
FetchContent_Declare(
    bw-tree
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/bw-tree.git"
    GIT_TAG "<commit_tag_you_want_to_use>"
)
FetchContent_MakeAvailable(bw-tree)

add_executable(
    <target_bin_name>
    [<source> ...]
)
target_link_libraries(
    <target_bin_name> PRIVATE
    dbgroup::bw_tree
)
```

### Construction

Use `BwTree::Builder` to construct a Bw-tree with non-default parameters. Parameters that are not set use their default values.

```cpp
using BwTree_t = ::dbgroup::index::bw_tree::BwTree<uint64_t, uint64_t>;

auto tree = BwTree_t::Builder{}
                .SetPageSize(8192)
                .SetGCInterval(100)
                .SetGCThreadNum(2)
                .SetReuseCapacity(256)
                .SetDeltaRecordThreshold(10)
                .SetMinNodeSize(1024)
                .SetMaxMergedSize(4096)
                .SetHelpingWaitTime(100)
                .Build();  // std::unique_ptr<BwTree_t>
```

`BwTreeFixLen::Builder` provides the same setters, and its `Build` returns `std::unique_ptr<BwTreeFixLen>`.

- `SetPageSize`: The page size for each node (default: `1024`). This must be a power of two in [512, 65536] and large enough to store three records of the maximum size (e.g., 1024-byte pages can store keys of up to 256 bytes with 8-byte payloads). With the default maximum sizes of variable-length data, indexes with both variable-length keys and payloads require 2048-byte or larger pages.
- `SetGCInterval`: The interval of garbage collection in milliseconds (default: `10`).
- `SetGCThreadNum`: The number of worker threads for garbage collection (default: `8`). If you construct many Bw-trees, share a mapping table by `SetMappingTable` because each standalone Bw-tree has its own threads.
- `SetReuseCapacity`: The maximum number of garbage-collected pages that each thread keeps for reuse, which is applied to base nodes and delta records separately (default: `kUnlimitedReuseCapacity`, i.e., no limit). Since these pages are supplied at every interval of garbage collection, a small value makes threads allocate most pages newly in update-intensive workloads. Values of `508` or more also do not limit the number of pages.
- `SetDeltaRecordThreshold`: Invoking consolidation if the number of delta records exceeds this threshold (default: `2 * log2(page_size / 128)`, e.g., `6` for 1024-byte pages and `10` for 4096-byte pages). This threshold must be in [1, 64].
- `SetMinNodeSize`: Invoking a merge-operation if the size of a node becomes lower than this threshold (default: `page_size / 8` or the maximum size of merged nodes if smaller). This threshold must not exceed the maximum size of merged nodes.
- `SetMaxMergedSize`: Merging a node with its right sibling only if their total size does not exceed this threshold (default: `page_size / 2`). This threshold must not exceed the page size.
- `SetHelpingWaitTime`: Waiting for other threads for this time in microseconds before helping their consolidation or splitting, or aborting their merging (default: `500`).
- `SetMappingTable`: A mapping table shared with other indexes. If it is set, the Bw-tree shares the table and its garbage collector, and so the page size and the parameters of garbage collection are ignored. In this case, you are responsible for releasing the garbage collector and the mapping table in a correct order.

If any parameter is invalid, `Build` throws `std::invalid_argument`.

#### Tuning Garbage Collection

Every update generates garbage (i.e., delta records and consolidated nodes), and so **memory usage can keep increasing under excessive updates** if garbage collection cannot keep up with them. The default parameters may be insufficient for update-intensive workloads with many threads. If memory usage keeps increasing in your workload, tune the parameters of garbage collection as follows:

- Increase the number of worker threads (`SetGCThreadNum`) first, especially on machines with many cores.
- Keep the interval (`SetGCInterval`) short because garbage generated during each interval remains in memory at least until the next collection.
- Do not set a small value to `SetReuseCapacity`. Pages exceeding the capacity are released and allocated again, which slows down both garbage collection and updates.

If you use `SetMappingTable`, set these parameters to the shared garbage collector instead because its own default values are used.

### Read/Write APIs

We provide the same read/write APIs for the implemented indexes. See [here](https://github.com/dbgroup-nagoya-u/index-benchmark/wiki/Common-APIs-for-Index-Implementations) for common APIs and usage examples.

### Comparators for In-Place Comparison

This library loads stored keys and passes them to `operator()` of a comparator by default. Fixed-length keys and variable-length keys that require alignment are copied in this step. If a comparator also has `CompareInPlace` (i.e., it satisfies the `::dbgroup::index::InPlaceComparable` concept in [cpp-utility](https://github.com/dbgroup-nagoya-u/cpp-utility)), searches in base nodes and delta chains use this function to compare keys without copying them, and one call is sufficient to check whether keys are equivalent. This is effective for variable-length keys, which are used by specializing `::dbgroup::index::IsVarLenData`, and large fixed-length keys. Note that base nodes with a few fixed-length keys (at most 512 bytes in total) of up to 64 bytes are searched linearly instead of using binary search.

```cpp
struct Comp {
  auto operator()(const Key& lhs, const Key& rhs) const noexcept -> bool;  // lhs < rhs

  // return a negative value, zero, or a positive value if key is less than, equal to, or greater than index_key
  auto CompareInPlace(const Key& key, size_t key_len, const void* index_key, size_t index_key_len) const noexcept -> int;
};
```

`CompareInPlace` must have the same order as `operator()`. This function must read only `[index_key, index_key + index_key_len)`. Since `index_key` may be unaligned, the alignment of keys must be one (e.g., strings and packed structures); otherwise, providing `CompareInPlace` causes a compile error. `::dbgroup::index::CompareAsCString` provides this function for null-terminated strings.

## Acknowledgments

This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP20K19804, JP21H03555, JP22H03594, and JP25K21206).

We used Claude, a generative AI model developed by Anthropic, to assist with development tasks such as debugging.

<!-- cSpell:disable -->
[^1]: [J. Levandoski, D. Lomet, and S. Sengupta, "The Bw-Tree: A B-tree for New Hardware Platforms,” In Proc. ICDE, pp. 302-313, 2013](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/bw-tree-icde2013-final.pdf).
