#ifndef _ASYNC_WORKER_HPP_
#define _ASYNC_WORKER_HPP_

#include <muduo/net/EventLoopThread.h>
#include <mutex>
#include "../mqcommon/threadpool.hpp"

class AsyncWorker
{
private:
    std::once_flag _loop_started;
    muduo::net::EventLoop* _loop = nullptr;

public:
    using async_ptr = std::shared_ptr<AsyncWorker>;
    muduo::net::EventLoopThread loopthread;
    ThreadPool pool;

    muduo::net::EventLoop* GetLoop()
    {
        std::call_once(_loop_started, [this] { _loop = loopthread.startLoop(); });
        return _loop;
    }
};

#endif
