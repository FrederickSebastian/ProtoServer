#ifndef _THREAD_POOL_
#define _THREAD_POOL_
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>


// 线程池没看懂

using Functor = std::function<void()>;

// 使用 C++17；销毁前，调用方必须保证没有其他线程继续访问线程池。
// 线程池不能在自己的任务中被销毁。
class ThreadPool
{
private:
    bool _stop = false; // 与任务队列一起由 _mutex 保护。
    std::mutex _mutex;
    std::vector<Functor> _tasks;
    std::condition_variable _cv;
    std::vector<std::thread> _pool;
    std::mutex _join_mutex; // 串行化多个外部线程的 Stop()/join()。

    static ThreadPool *&current_pool()
    {
        static thread_local ThreadPool *pool = nullptr;
        return pool;
    }

    void entry()
    {
        current_pool() = this;
        while (true)
        {
            std::vector<Functor> temp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _cv.wait(lock, [this]()
                         { return _stop || !_tasks.empty(); });
                if (_stop && _tasks.empty())
                    break;
                temp.swap(_tasks); // 保留整批取任务的方式。
            } // 先释放锁，任务才能并行执行，也才能在任务中继续 push。

            for (auto &task : temp)
                task();
        }
        current_pool() = nullptr;
    }

public:
    using thr_pol_ptr = std::shared_ptr<ThreadPool>;

    explicit ThreadPool(int threadcount = 1)
    {
        if (threadcount <= 0)
            throw std::invalid_argument("ThreadPool requires at least one thread");

        _pool.reserve(static_cast<std::size_t>(threadcount));
        try
        {
            for (int i = 0; i < threadcount; ++i)
                _pool.emplace_back(&ThreadPool::entry, this);
        }
        catch (...)
        {
            // 构造失败时析构函数不会执行，必须回收已经启动的线程。
            Stop();
            throw;
        }
    }

    ~ThreadPool()
    {
        Stop();
    }

    // auto ... -> T 是尾置返回类型，便于用模板参数表达任务结果的类型。
    // 原来的 decltype(func(args...)) 只推导类型，不会真的调用函数；但命名的
    // func/args 都是左值，推导结果未必符合实际执行方式，也不支持成员指针调用。
    // 此处将函数和参数按值保存，执行时移动给 std::invoke；invoke_result_t
    // 按相同规则推导结果 R，也支持成员函数指针和只能移动的参数。
    // 若需要传引用，请显式使用 std::ref/std::cref。
    //
    // push 提交时任务通常还没完成，因此返回 future<R>，由 get() 等待并取得
    // 结果；例如返回 int 的任务对应 future<int>。void 任务对应 future<void>，
    // get() 等待完成；任务中的异常也会通过 get() 重新抛出。
    template <typename F, typename... Args>
    auto push(F &&func, Args &&...args)
        -> std::future<std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>>
    {
        using ret_type = std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>;
        auto task = std::make_shared<std::packaged_task<ret_type()>>(
            [fn = std::forward<F>(func),
             arguments = std::tuple<std::decay_t<Args>...>(
                 std::forward<Args>(args)...)]() mutable -> ret_type
            {
                return std::apply(std::move(fn), std::move(arguments));
            });

        // packaged_task 将任务的返回值/异常写入与 future 共享的状态。
        // ret_type 是类型名，不能写 return ret_type；应返回这个 future 对象。
        auto result = task->get_future();
        {
            std::lock_guard<std::mutex> lock(_mutex);
            if (_stop)
                throw std::runtime_error("Cannot push to a stopped ThreadPool");

            // packaged_task 不可复制；用可复制的 shared_ptr 包装，才能存入
            // std::function<void()>，并让任务存活到工作线程执行完毕。
            _tasks.emplace_back([task]()
                                { (*task)(); });
        }
        _cv.notify_one();
        return result;
    }

    // 等待已经接收的任务执行完成；允许外部线程重复或并发调用。
    void Stop()
    {
        // 必须在获取 _join_mutex 前检查，避免外部线程等待当前任务结束时死锁。
        if (current_pool() == this)
            throw std::logic_error("A worker cannot stop its own ThreadPool");

        std::lock_guard<std::mutex> join_lock(_join_mutex);
        {
            // 条件变量的谓词在同一把锁下修改，避免检查条件与进入等待之间丢失通知。
            std::lock_guard<std::mutex> lock(_mutex);
            _stop = true;
        }
        _cv.notify_all();
        for (auto &thread : _pool)
        {
            if (thread.joinable())
                thread.join();
        }
    }
};

#endif // DEMO_PACKAGED_TASK_THREADPOOL_HPP
