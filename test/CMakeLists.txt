#------------------------------------------------------------------------------#
# Configuration: our libraries
#------------------------------------------------------------------------------#

FetchContent_Declare(
  index_fixtures
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/index-fixtures"
  GIT_TAG "846a78d38b2982d7e041143261dd4d7f2372ddfb" # v0.6.0
)
FetchContent_MakeAvailable(index_fixtures)

#------------------------------------------------------------------------------#
# Build Unit Tests
#------------------------------------------------------------------------------#

# define function to add unit tests in the same format
function(ADD_DBGROUP_TEST DBGROUP_TEST_TARGET)
  add_executable(${DBGROUP_TEST_TARGET}
    "${CMAKE_CURRENT_SOURCE_DIR}/${DBGROUP_TEST_TARGET}.cpp"
  )
  target_compile_features(${DBGROUP_TEST_TARGET} PRIVATE
    "cxx_std_20"
  )
  target_compile_options(${DBGROUP_TEST_TARGET} PRIVATE
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
    -Wall
    -Wextra
  )
  target_link_libraries(${DBGROUP_TEST_TARGET} PRIVATE
    dbgroup::${PROJECT_NAME}
    dbgroup::index_fixtures
  )
  add_test(NAME ${DBGROUP_TEST_TARGET} COMMAND $<TARGET_FILE:${DBGROUP_TEST_TARGET}>)
endfunction()

# add unit tests to build targets
ADD_DBGROUP_TEST("delta_record_test")
ADD_DBGROUP_TEST("bw_tree_test")
ADD_DBGROUP_TEST("single_thread_test")
ADD_DBGROUP_TEST("single_thread_varlen_test")
ADD_DBGROUP_TEST("multi_thread_test")
ADD_DBGROUP_TEST("multi_thread_varlen_test")

# let CTest schedule multi-threaded tests by the number of their worker threads
set_tests_properties(
  "multi_thread_test"
  "multi_thread_varlen_test"
  PROPERTIES PROCESSORS ${DBGROUP_TEST_THREAD_NUM}
)
set_tests_properties("bw_tree_test" PROPERTIES PROCESSORS 4)
