# Bw-Tree

[![Ubuntu-20.04](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/unit_tests.yaml/badge.svg)](https://github.com/dbgroup-nagoya-u/bw-tree/actions/workflows/unit_tests.yaml)

This repository is an open source implementation of a Bw-tree[^1] for research use. The purpose of this implementation is to reproduce a Bw-tree and measure its performance.

- [Build](#build)
    - [Prerequisites](#prerequisites)
    - [Build Options](#build-options)
    - [Build and Run Unit Tests](#build-and-run-unit-tests)
- [Usage](#usage)
    - [Linking by CMake](#linking-by-cmake)
    - [Implemented Bw-Tree Variants](#implemented-bw-tree-variants)
    - [Read/Write APIs](#readwrite-apis)
- [Acknowledgments](#acknowledgments)

## Build

**Note**: this is a header-only library. You can use this without pre-build.

### Prerequisites

```bash
sudo apt update && sudo apt install -y build-essential cmake
```

### Build Options

#### Tuning Parameters

- `BW_TREE_PAGE_SIZE`: Page size in bytes (default `1024`).
- `BW_TREE_MAX_DELTA_RECORD_NUM`: Waiting for other threads (or helping them) if the number of delta records exceeds this threshold (default `64`).
- `BW_TREE_MAX_VARLEN_KEY_SIZE`: The expected maximum size of a variable-length key (default `128`).
- `BW_TREE_MAX_VARLEN_PAYLOAD_SIZE`: The expected maximum size of a variable-length payload (default `128`).
- `BW_TREE_DEFAULT_HELPING_WAIT_TIME`: The default time for waiting for other threads before helping their SMOs [us] (default `100`).

The following parameters are given to the constructors of `BwTree` instead of build options.

- `delta_threshold`: Invoking consolidation if the number of delta records exceeds this threshold (default: twice the position of the set bit in `page_size / 256`).
- `min_node_size`: Invoking a merge-operation if the size of a node becomes lower than this threshold (default: `page_size / 8` or `max_merged_size` if smaller). This threshold must not exceed `max_merged_size`.
- `max_merged_size`: Merging a node with its right sibling only if their total size does not exceed this threshold (default: `page_size / 2`). This threshold must not exceed the page size.
- `helping_wait_us`: Waiting for other threads for this time [us] before helping their consolidation or splitting, or aborting their merging (default: `BW_TREE_DEFAULT_HELPING_WAIT_TIME`).

#### Build Options for Unit Testing

- `BW_TREE_BUILD_TESTS`: Building unit tests for this library if `ON` (default `OFF`).
- `DBGROUP_TEST_THREAD_NUM`: The maximum number of threads to perform unit tests (default `8`).
- `DBGROUP_TEST_RANDOM_SEED`: A fixed seed value to reproduce unit tests (default `0`).
- `DBGROUP_TEST_EXEC_NUM`: The number of executions per a thread (default `1E5`).
- `DBGROUP_TEST_OVERRIDE_MIMALLOC`: Override entire memory allocation with mimalloc (default `OFF`).
    - NOTE: we use `find_package(mimalloc 1.7 REQUIRED)` to link mimalloc.

### Build and Run Unit Tests

```bash
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release -DBW_TREE_BUILD_TESTS=ON ..
make -j
ctest -C Release
```

## Usage

### Linking by CMake

1. Download the files in any way you prefer (e.g., `git submodule`).

    ```bash
    cd <your_project_workspace>
    mkdir external
    git submodule add https://github.com/dbgroup-nagoya-u/bw-tree.git external/bw-tree
    ```

1. Add this library to your build in `CMakeLists.txt`.

    ```cmake
    add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/external/bw-tree")

    add_executable(
      <target_bin_name>
      [<source> ...]
    )
    target_link_libraries(
      <target_bin_name> PRIVATE
      dbgroup::bw_tree
    )
    ```

### Implemented Bw-Tree Variants

We implement a Bw-tree as the following class:

- `::dbgroup::index::bw_tree::BwTree`

Our Bw-tree optimizes its node layout with fixed-length data (i.e., non-string keys). If you want to control the node layout, please use the following aliases:

- `::dbgroup::index::bw_tree::BwTreeVarLen`
- `::dbgroup::index::bw_tree::BwTreeFixLen`

### Construction

Use `BwTree::Builder` to construct a Bw-tree with non-default parameters. Parameters that are not set use their default values (see the tuning parameters above).

```cpp
using BwTree_t = ::dbgroup::index::bw_tree::BwTree<uint64_t, uint64_t>;

auto tree = BwTree_t::Builder{}
                .SetPageSize(8192)
                .SetGCInterval(10)
                .SetGCThreadNum(1)
                .SetDeltaRecordThreshold(10)
                .SetMinNodeSize(1024)
                .SetMaxMergedSize(4096)
                .SetHelpingWaitTime(100)
                .Build();  // std::unique_ptr<BwTree_t>
```

If you set a mapping table with `SetMappingTable`, the Bw-tree shares the table and its garbage collector with other indexes, and so the page size and the parameters of garbage collection are ignored. In this case, you are responsible for releasing the garbage collector and the mapping table in a correct order.

### Read/Write APIs

We provide the same read/write APIs for the implemented indexes. See [here](https://github.com/dbgroup-nagoya-u/index-benchmark/wiki/Common-APIs-for-Index-Implementations) for common APIs and usage examples.

## Acknowledgments

This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP20K19804, JP21H03555, and JP22H03594).

[^1]: [J. Levandoski, D. Lomet, and S. Sengupta, "The Bw-Tree: A B-tree for New Hardware Platforms,” In Proc. ICDE, pp. 302-313, 2013](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/bw-tree-icde2013-final.pdf).
