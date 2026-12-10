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
sudo apt update && sudo apt install -y build-essential cmake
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

### Construction

Use `BwTree::Builder` to construct a Bw-tree with non-default parameters. Parameters that are not set use their default values.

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

`BwTreeFixLen::Builder` provides the same setters, and its `Build` returns `std::unique_ptr<BwTreeFixLen>`.

- `SetPageSize`: The page size for each node (default: `4096`). This must be a power of two in [512, 65536] and large enough to store records of the maximum size.
- `SetGCInterval`: The interval of garbage collection in milliseconds (default: `100`).
- `SetGCThreadNum`: The number of worker threads for garbage collection (default: `2`).
- `SetDeltaRecordThreshold`: Invoking consolidation if the number of delta records exceeds this threshold (default: `2 * log2(page_size / 128)`, e.g., `4` for 512-byte pages and `10` for 4096-byte pages). This threshold must be in [1, 64].
- `SetMinNodeSize`: Invoking a merge-operation if the size of a node becomes lower than this threshold (default: `page_size / 8` or the maximum size of merged nodes if smaller). This threshold must not exceed the maximum size of merged nodes.
- `SetMaxMergedSize`: Merging a node with its right sibling only if their total size does not exceed this threshold (default: `page_size / 2`). This threshold must not exceed the page size.
- `SetHelpingWaitTime`: Waiting for other threads for this time in microseconds before helping their consolidation or splitting, or aborting their merging (default: `500`).
- `SetMappingTable`: A mapping table shared with other indexes. If it is set, the Bw-tree shares the table and its garbage collector, and so the page size and the parameters of garbage collection are ignored. In this case, you are responsible for releasing the garbage collector and the mapping table in a correct order.

If any parameter is invalid, `Build` throws `std::invalid_argument`.

### Read/Write APIs

We provide the same read/write APIs for the implemented indexes. See [here](https://github.com/dbgroup-nagoya-u/index-benchmark/wiki/Common-APIs-for-Index-Implementations) for common APIs and usage examples.

## Acknowledgments

This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP20K19804, JP21H03555, JP22H03594, and JP25K21206).

We used Claude, a generative AI model developed by Anthropic, to assist with development tasks such as debugging.

<!-- cSpell:disable -->
[^1]: [J. Levandoski, D. Lomet, and S. Sengupta, "The Bw-Tree: A B-tree for New Hardware Platforms,” In Proc. ICDE, pp. 302-313, 2013](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/bw-tree-icde2013-final.pdf).
