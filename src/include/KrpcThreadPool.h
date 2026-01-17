#ifndef _KrpThreadPool_H
#define _KrpThreadPool_H

#include <vector>
#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <atomic>

class KrpcThreadPool {
public:
    explicit KrpcThreadPool(size_t threads = std::thread::hardware_concurrency())
        : stop_(false)
    {
        for (size_t i = 0; i < threads; i++) {
            workers_.emplace_back([this]() {
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lock(mu_);
                        cond_.wait(lock, [this] () {
                            return stop_ || !tasks_.empty();
                        });

                        if (stop_ && tasks_.empty()) return;
                        
                        task = std::move(tasks_.front());
                        tasks_.pop();
                    }
                    task();
                }
            });
        }
    }

    ~KrpcThreadPool() {
        {
            std::unique_lock<std::mutex> lock(mu_);
            stop_ = true;
        }

        cond_.notify_all();
        for (auto& t : workers_) t.join();
    }

    void Enqueue(std::function<void()> f) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            tasks_.push(std::move(f));
        }
        cond_.notify_one();
    }
private:
    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;
    std::mutex mu_;
    std::condition_variable cond_;
    std::atomic<bool> stop_;
};
#endif