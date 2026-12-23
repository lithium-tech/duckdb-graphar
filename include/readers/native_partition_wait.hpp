#pragma once

#include <duckdb/function/table_function.hpp>
#include <duckdb/parallel/interrupt.hpp>

#include <mutex>

namespace duckdb::graphar_scan {

// Bridge to the same DuckDB task registration mechanism as the hop phase
// barrier. The queue lock serializes registration with publication; callbacks
// run only after both locks are released. No extension-owned worker exists.
class NativePartitionWait {
public:
    using Request = TableFunctionInput*;

    bool Park(Request input) {
        if (!input || input->results_execution_mode != AsyncResultsExecutionMode::TASK_EXECUTOR ||
            !input->interrupt_state || !input->interrupt_state->CanCallback())
            return false;
        annotated_unique_lock<annotated_mutex> guard(waiting.lock);
        return waiting.BlockTask(*input->interrupt_state);
    }

    void Wake(std::unique_lock<std::mutex>& guard) {
        auto tasks = [&] {
            annotated_unique_lock<annotated_mutex> lock(waiting.lock);
            return waiting.TakeBlockedTasks();
        }();
        if (tasks.empty()) return;
        guard.unlock();
        for (auto& task : tasks) task.Callback();
        guard.lock();
    }

private:
    StateWithBlockableTasks waiting;
};

}  // namespace duckdb::graphar_scan
