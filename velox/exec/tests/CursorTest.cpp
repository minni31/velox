/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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

#include "velox/exec/Cursor.h"

#include <folly/OperationCancelled.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/GlobalExecutor.h>
#include <folly/executors/InlineExecutor.h>
#include <folly/executors/ManualExecutor.h>
#include <folly/executors/ThreadPoolExecutor.h>
#include <folly/futures/Future.h>
#include <folly/synchronization/Baton.h>
#include <gmock/gmock.h>
#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/testutil/TestValue.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

using namespace facebook::velox;

namespace facebook::velox::exec::test {

// Runs functions on a CPU thread pool and synchronizes their start with the
// caller.
class EagerExecutor : public folly::Executor {
 public:
  explicit EagerExecutor(size_t numThreads) : executor_{numThreads} {}

  // Returns after 'function' begins, without waiting for it to finish.
  void add(folly::Func function) override {
    auto started = std::make_shared<folly::Baton<>>();
    executor_.add([started, function = std::move(function)]() mutable {
      started->post();
      function();
    });
    started->wait();
  }

 private:
  // Runs scheduled functions on separate threads.
  folly::CPUThreadPoolExecutor executor_;
};

// Records executor destruction without extending the executor's lifetime.
class ExecutorDestructionObserver
    : public folly::ThreadPoolExecutor::TaskObserver {
 public:
  explicit ExecutorDestructionObserver(
      std::shared_ptr<std::atomic<bool>> destroyed)
      : destroyed_(std::move(destroyed)) {}

  ~ExecutorDestructionObserver() override {
    destroyed_->store(true);
  }

 private:
  std::shared_ptr<std::atomic<bool>> destroyed_;
};

class CursorTest : public OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    input_ = makeRowVector({
        makeFlatVector<int64_t>({0, 1, 2, 3, 4, 5, 6, 7, 8, 9}),
    });
  }

  void TearDown() override {
    // Release the input before OperatorTestBase::TearDown() resets pool_.
    input_.reset();
    OperatorTestBase::TearDown();
  }

  RowVectorPtr input_;

  CursorParameters makeParams(bool serialExecution) {
    CursorParameters params;
    params.planNode =
        PlanBuilder()
            .values(
                {input_, input_, input_}, /*parallelizable=*/!serialExecution)
            .planNode();
    params.serialExecution = serialExecution;
    return params;
  }

  std::unique_ptr<TaskCursor> makeBlockedCursor(
      folly::ManualExecutor& executor) {
    auto params = makeParams(/*serialExecution=*/false);
    params.queryCtx = core::QueryCtx::create(&executor);
    params.bufferedBytes = 1;
    auto cursor = TaskCursor::create(params);
    cursor->start();
    executor.drain();
    EXPECT_THAT(
        cursor->task()->taskStats().numBlockedDrivers,
        testing::UnorderedElementsAre(
            testing::Pair(BlockingReason::kWaitForConsumer, 1)));
    return cursor;
  }

  static void assertProducerReleased(Task& task) {
    ASSERT_TRUE(task.allDriversClosedFuture().isReady());
    const auto& closedDrivers = task.testingDriversClosedByTask();
    ASSERT_THAT(closedDrivers, testing::SizeIs(1));
    EXPECT_TRUE(closedDrivers.front().expired());
  }

  static void withBusyGlobalPool(const std::function<void()>& test) {
    auto executor = folly::getGlobalCPUExecutor();
    const auto numThreads = folly::getGlobalCPUExecutorCounters().numThreads;
    std::mutex mutex;
    std::condition_variable cv;
    size_t numStarted{0};
    bool released{false};
    std::vector<folly::Future<folly::Unit>> blockers;
    auto cleanup = folly::makeGuard([&] {
      {
        std::lock_guard<std::mutex> lock(mutex);
        released = true;
      }
      cv.notify_all();
      for (auto& blocker : blockers) {
        blocker.wait();
      }
    });
    for (size_t i = 0; i < numThreads; ++i) {
      blockers.push_back(folly::via(executor.get(), [&] {
        std::unique_lock<std::mutex> lock(mutex);
        ++numStarted;
        cv.notify_all();
        cv.wait(lock, [&] { return released; });
      }));
    }
    {
      std::unique_lock<std::mutex> lock(mutex);
      ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10), [&] {
        return numStarted == numThreads;
      }));
    }
    test();
  }

  void assertCursorDestroyedInlineWithOwnedExecutor(TaskState terminalState) {
    constexpr std::chrono::seconds kTimeout{10};
    constexpr std::string_view kErrorMessage{"injected driver error"};
    folly::Baton<> driverEntered;
    folly::Baton<> releaseDriver;
    std::mutex cursorMutex;
    auto cursor = TaskCursor::create(makeParams(/*serialExecution=*/false));
    auto task = cursor->task();
    auto deleted = task->taskDeletionFuture();
    auto resumed = folly::Future<folly::Unit>::makeEmpty();
    auto destroyCursor = [&] {
      std::unique_ptr<TaskCursor> cursorToDestroy;
      {
        std::lock_guard<std::mutex> lock(cursorMutex);
        cursorToDestroy = std::move(cursor);
      }
      // Destroy outside the lock: closing can resume the consumer inline.
    };
    SCOPED_TESTVALUE_SET(
        "facebook::velox::exec::Driver::runInternal",
        std::function<void(void*)>([&](void* /*unused*/) {
          driverEntered.post();
          releaseDriver.wait();
          if (terminalState == TaskState::kFailed) {
            throw std::runtime_error(std::string(kErrorMessage));
          }
        }));
    bool driverReleased{false};
    auto cleanup = folly::makeGuard([&] {
      task->requestCancel();
      if (!driverReleased) {
        releaseDriver.post();
      }
      destroyCursor();
      if (resumed.valid()) {
        resumed.wait();
      }
      task.reset();
      EXPECT_TRUE(std::move(deleted).wait(kTimeout));
    });

    ContinueFuture future = ContinueFuture::makeEmpty();
    ASSERT_FALSE(cursor->moveNext(&future));
    ASSERT_TRUE(future.valid());
    ASSERT_TRUE(driverEntered.try_wait_for(kTimeout));
    resumed = std::move(future)
                  .via(&folly::InlineExecutor::instance())
                  .thenValue([&](auto) {
                    EXPECT_FALSE(task->allDriversClosedFuture().isReady());
                    destroyCursor();
                  });

    switch (terminalState) {
      case TaskState::kCanceled:
        EXPECT_FALSE(task->requestCancel().isReady());
        break;
      case TaskState::kAborted:
        EXPECT_FALSE(task->requestAbort().isReady());
        break;
      case TaskState::kFailed:
        break;
      default:
        VELOX_UNREACHABLE();
    }
    if (terminalState != TaskState::kFailed) {
      ASSERT_TRUE(resumed.isReady());
    }
    releaseDriver.post();
    driverReleased = true;
    ASSERT_TRUE(resumed.wait(kTimeout).isReady());
    std::move(resumed).get();
    ASSERT_TRUE(task->allDriversClosedFuture().wait(kTimeout));
    EXPECT_EQ(cursor, nullptr);
    EXPECT_EQ(task->state(), terminalState);
    if (terminalState == TaskState::kFailed) {
      EXPECT_EQ(task->errorMessage(), kErrorMessage);
    }
  }

  // Drains a cursor through the non-blocking moveNext(future) protocol, waiting
  // on the returned future whenever the cursor reports it is blocked. Returns
  // the total number of output rows.
  static int64_t drainAsync(TaskCursor& cursor) {
    int64_t rows{0};
    for (;;) {
      ContinueFuture future = ContinueFuture::makeEmpty();
      if (cursor.moveNext(&future)) {
        rows += cursor.current()->size();
        continue;
      }
      if (!future.valid()) {
        break;
      }
      future.wait();
    }
    return rows;
  }

  static int64_t drainSync(TaskCursor& cursor) {
    int64_t rows{0};
    while (cursor.moveNext()) {
      rows += cursor.current()->size();
    }
    return rows;
  }
};

// The async drain protocol returns the same data as the blocking drain, for
// both the parallel (multi-threaded) and serial cursors.
TEST_F(CursorTest, asyncDrainParallel) {
  auto cursor = TaskCursor::create(makeParams(/*serialExecution=*/false));
  EXPECT_EQ(drainAsync(*cursor), 30);
}

TEST_F(CursorTest, asyncDrainSerial) {
  auto cursor = TaskCursor::create(makeParams(/*serialExecution=*/true));
  EXPECT_EQ(drainAsync(*cursor), 30);
}

TEST_F(CursorTest, asyncMatchesSync) {
  auto syncCursor = TaskCursor::create(makeParams(/*serialExecution=*/false));
  const int64_t syncRows = drainSync(*syncCursor);

  folly::ManualExecutor executor;
  auto params = makeParams(/*serialExecution=*/false);
  params.queryCtx = core::QueryCtx::create(&executor);
  auto asyncCursor = TaskCursor::create(params);
  asyncCursor->start();
  executor.drain();
  ASSERT_TRUE(asyncCursor->task()->isFinished());
  EXPECT_EQ(drainAsync(*asyncCursor), syncRows);
}

// With multiple output drivers (producers), a blocked async consumer must still
// be woken and drain to completion. Exercises terminal-only consumer signaling:
// a non-terminal producer finishing must not be relied on to wake the consumer,
// and the terminal one must — a missed wakeup here would hang the drain.
TEST_F(CursorTest, asyncDrainParallelMultipleProducers) {
  constexpr int32_t kNumDrivers = 4;
  // input_ holds 10 rows; the plan emits 3 copies and, being parallelizable,
  // replicates that full 30-row set on each driver.
  constexpr int64_t kRowsPerDriver = 3 * 10;

  CursorParameters params;
  params.planNode =
      PlanBuilder()
          .values({input_, input_, input_}, /*parallelizable=*/true)
          .planNode();
  params.serialExecution = false;
  params.maxDrivers = kNumDrivers;

  auto cursor = TaskCursor::create(params);
  cursor->start();
  // The driver count is fixed by maxDrivers at task creation (not timing), so
  // pin it exactly: a regression that ran a single producer would both miss the
  // multi-producer wakeup path and fail here loudly.
  EXPECT_EQ(cursor->task()->numOutputDrivers(), kNumDrivers);
  EXPECT_EQ(drainAsync(*cursor), kNumDrivers * kRowsPerDriver);
}

TEST_F(CursorTest, producerCountInitialization) {
  constexpr int32_t kNumDrivers = 32;
  auto executor = std::make_shared<EagerExecutor>(kNumDrivers);
  CursorParameters params;
  params.planNode =
      PlanBuilder()
          .values(std::vector<RowVectorPtr>{}, /*parallelizable=*/true)
          .planNode();
  params.queryCtx = core::QueryCtx::create(executor.get());
  params.maxDrivers = kNumDrivers;

  auto cursor = TaskCursor::create(params);
  EXPECT_EQ(drainAsync(*cursor), 0);
}

TEST_F(CursorTest, taskIdPrefix) {
  auto params = makeParams(/*serialExecution=*/false);
  params.taskIdPrefix = "my_task";

  auto cursor = TaskCursor::create(params);
  EXPECT_THAT(cursor->task()->taskId(), testing::StartsWith("my_task_"));
  EXPECT_EQ(drainSync(*cursor), 30);
}

TEST_F(CursorTest, setErrorConcurrentWithMoveNext) {
  constexpr std::string_view kErrorMessage{"injected cursor error"};

  auto cursor = TaskCursor::create(makeParams(/*serialExecution=*/false));

  const auto error = [&] {
    try {
      VELOX_FAIL("{}", kErrorMessage);
    } catch (...) {
      return std::current_exception();
    }
  }();
  cursor->setError(error);
  cursor->start();

  std::barrier startBarrier{2};
  std::thread errorThread([&] {
    startBarrier.arrive_and_wait();
    cursor->setError(error);
  });

  startBarrier.arrive_and_wait();
  std::exception_ptr cursorError;
  try {
    cursor->moveNext();
  } catch (...) {
    cursorError = std::current_exception();
  }
  errorThread.join();

  ASSERT_TRUE(cursorError);
  VELOX_ASSERT_THROW(std::rethrow_exception(cursorError), kErrorMessage);
}

TEST_F(CursorTest, cancelReleasesBlockedProducer) {
  folly::ManualExecutor executor;
  auto cursor = makeBlockedCursor(executor);
  auto cleanup = folly::makeGuard([&] {
    cursor.reset();
    executor.drain();
  });

  cursor->task()->requestCancel().wait();
  executor.drain();
  assertProducerReleased(*cursor->task());

  ContinueFuture future = ContinueFuture::makeEmpty();
  EXPECT_THROW(cursor->moveNext(&future), folly::OperationCancelled);
}

TEST_F(CursorTest, abortReleasesBlockedProducer) {
  folly::ManualExecutor executor;
  auto cursor = makeBlockedCursor(executor);
  auto cleanup = folly::makeGuard([&] {
    cursor.reset();
    executor.drain();
  });

  cursor->task()->requestAbort().wait();
  executor.drain();
  assertProducerReleased(*cursor->task());

  ContinueFuture future = ContinueFuture::makeEmpty();
  VELOX_ASSERT_THROW(cursor->moveNext(&future), "Aborted for external error");
}

TEST_F(CursorTest, errorReleasesBlockedProducer) {
  folly::ManualExecutor executor;
  auto cursor = makeBlockedCursor(executor);
  auto cleanup = folly::makeGuard([&] {
    cursor.reset();
    executor.drain();
  });

  cursor->task()->setError("injected task error");
  executor.drain();
  assertProducerReleased(*cursor->task());

  ContinueFuture future = ContinueFuture::makeEmpty();
  EXPECT_THAT(
      [&] { cursor->moveNext(&future); },
      testing::ThrowsMessage<std::runtime_error>(
          testing::StrEq("injected task error")));
}

DEBUG_ONLY_TEST_F(CursorTest, cancelAfterConsumerWakeupSelected) {
  constexpr std::chrono::seconds kTimeout{10};
  for (const bool withOutput : {false, true}) {
    SCOPED_TRACE(withOutput);
    folly::Baton<> startProducing;
    folly::Baton<> wakeupSelected;
    folly::Baton<> releaseWakeup;
    auto params = makeParams(/*serialExecution=*/false);
    if (!withOutput) {
      params.planNode =
          PlanBuilder().values(std::vector<RowVectorPtr>{}).planNode();
    }
    auto cursor = TaskCursor::create(params);
    auto task = cursor->task();
    auto deleted = task->taskDeletionFuture();
    auto resumed = folly::Future<folly::Unit>::makeEmpty();
    SCOPED_TESTVALUE_SET(
        "facebook::velox::exec::Driver::runInternal",
        std::function<void(void*)>(
            [&](void* /*unused*/) { startProducing.wait(); }));
    SCOPED_TESTVALUE_SET(
        "facebook::velox::exec::TaskQueue::notifyConsumer",
        std::function<void(ContinuePromise*)>([&](ContinuePromise*) {
          if (driverThreadContext() != nullptr) {
            wakeupSelected.post();
            releaseWakeup.wait();
          }
        }));
    auto cleanup = folly::makeGuard([&] {
      task->requestCancel();
      if (!startProducing.ready()) {
        startProducing.post();
      }
      if (!releaseWakeup.ready()) {
        releaseWakeup.post();
      }
      if (resumed.valid()) {
        resumed.wait();
      }
      cursor.reset();
      task.reset();
      EXPECT_TRUE(std::move(deleted).wait(kTimeout));
    });

    ContinueFuture future = ContinueFuture::makeEmpty();
    ASSERT_FALSE(cursor->moveNext(&future));
    ASSERT_TRUE(future.valid());
    resumed = std::move(future)
                  .via(&folly::InlineExecutor::instance())
                  .thenValue([&](auto) {
                    EXPECT_FALSE(task->allDriversClosedFuture().isReady());
                    EXPECT_THROW(cursor->moveNext(), folly::OperationCancelled);
                    cursor.reset();
                  });
    startProducing.post();
    ASSERT_TRUE(wakeupSelected.try_wait_for(kTimeout));

    auto cancellation = task->requestCancel();
    EXPECT_FALSE(cancellation.isReady());
    EXPECT_FALSE(resumed.isReady());
    releaseWakeup.post();
    ASSERT_TRUE(resumed.wait(kTimeout).isReady());
    std::move(resumed).get();
    ASSERT_TRUE(std::move(cancellation).wait(kTimeout));
    EXPECT_EQ(cursor, nullptr);
  }
}

TEST_F(CursorTest, cursorDestructionJoinsOwnedExecutor) {
  withBusyGlobalPool([&] {
    for (const bool readAll : {false, true}) {
      SCOPED_TRACE(readAll);
      auto cursor = TaskCursor::create(makeParams(/*serialExecution=*/false));
      auto deleted = cursor->task()->taskDeletionFuture();
      auto executorDestroyed = std::make_shared<std::atomic<bool>>(false);
      auto* executor = dynamic_cast<folly::CPUThreadPoolExecutor*>(
          cursor->task()->queryCtx()->executor());
      ASSERT_NE(executor, nullptr);
      executor->addTaskObserver(
          std::make_unique<ExecutorDestructionObserver>(executorDestroyed));

      if (readAll) {
        EXPECT_EQ(drainAsync(*cursor), 30);
      } else {
        ASSERT_TRUE(cursor->moveNext());
      }
      cursor.reset();
      EXPECT_TRUE(executorDestroyed->load());
      EXPECT_TRUE(std::move(deleted).wait(std::chrono::seconds(10)));
    }
  });
}

DEBUG_ONLY_TEST_F(
    CursorTest,
    destroyCursorInlineWithOwnedExecutorAndBusyGlobalPool) {
  withBusyGlobalPool([&] {
    assertCursorDestroyedInlineWithOwnedExecutor(TaskState::kCanceled);
  });
}

DEBUG_ONLY_TEST_F(CursorTest, destroyCursorInlineOnAbortWithOwnedExecutor) {
  assertCursorDestroyedInlineWithOwnedExecutor(TaskState::kAborted);
}

DEBUG_ONLY_TEST_F(
    CursorTest,
    destroyCursorInlineOnWorkerErrorWithOwnedExecutor) {
  assertCursorDestroyedInlineWithOwnedExecutor(TaskState::kFailed);
}

// The serial cursor surfaces cancellation as folly::OperationCancelled too,
// rather than reporting a terminated task as end-of-stream (false with an
// invalid future).
TEST_F(CursorTest, cancelSurfacesErrorSerial) {
  auto cursor = TaskCursor::create(makeParams(/*serialExecution=*/true));
  cursor->start();
  cursor->task()->requestCancel().wait();

  ContinueFuture future = ContinueFuture::makeEmpty();
  EXPECT_THROW(cursor->moveNext(&future), folly::OperationCancelled);
}

} // namespace facebook::velox::exec::test
