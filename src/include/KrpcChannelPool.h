#ifndef _KrpcChannelPool_H_
#define _KrpcChannelPool_H_

#include <vector>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <atomic>
#include <chrono>
#include <sys/epoll.h>
#include <unordered_map>

#include "Krpcchannel.h"
#include "KrpcLogger.h"

// 一个最简单的连接池：
// - 内部维护 N 条 KrpcChannel
// - 多线程安全地“借用 / 归还”连接
// - 目前假设所有 Channel 配置相同（use_zk=false）
class KrpcChannelPool {
public:
    // 单例访问 
    // 第一次调用 Instance() 时，构造一个池子对象
    static KrpcChannelPool& Instance() {
        // 第一次调用时构造，后面都是同一个实例
        static KrpcChannelPool instance(4);
        return instance;
    }
    // 禁止拷贝，赋值
    KrpcChannelPool(const KrpcChannelPool&) = delete;
    KrpcChannelPool& operator = (const KrpcChannelPool&) = delete;
    // 从池子里“借”一个连接
    // 返回的是shared_ptr, 调用者使用完后调用Release归还
    std::shared_ptr<KrpcChannel> Acquire() {
        std::unique_lock<std::mutex> lock(m_mutex);

        m_cv.wait(lock, [this] () {
            for (bool used : m_in_use) {
                if (!used) return true;
            }
            return false;
        });

        // 找到第一个空闲的连接
        for (size_t i = 0; i < m_channels.size(); i++) {
            if (!m_in_use[i]) {
                m_in_use[i] = true;
                
                KrpcLogger::INFO("[KrpcChannelPool] Acquire channel index: " + std::to_string(i));
                return m_channels[i];
            }
        }
        // 理论上不会到这里（因为 wait 条件已经保证有空闲）
        return nullptr;
    };
    // 归还连接
    void Release(const std::shared_ptr<KrpcChannel>& channel) {
        if (!channel) return;

        std::unique_lock<std::mutex> lock(m_mutex);
        
        for (size_t i = 0; i < m_channels.size(); i++) {
            // m_channels[i] 是池子第 i 个连接（shared_ptr<KrpcChannel>）；
            // 用 .get() 拿底层裸指针比较：
            // 如果指向的是同一个对象，就说明这个 channel 就是池子里第 i 个那个。
            if (m_channels[i].get() == channel.get()) {
                if (!m_in_use[i]) {
                    KrpcLogger::Warning("[KrpcChannelPool] Release an already free channel, index: " + std::to_string(i));
                }

                m_in_use[i] = false;
                m_cv.notify_one();
                return;
            }
            
        }
        KrpcLogger::ERROR("[KrpcChannelPool] Try to release unknown channel");
    }

    //===============================
    void RegisterFd(int fd, KrpcChannel* ch) {
        if (epoll_fd_ == -1 || fd < 0 || !ch) return;

        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLRDHUP | EPOLLERR; // 读，对端关闭，错误
        ev.data.fd = fd;
        // 尝试ADD， 若已存在则MOD
        if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) == -1) {
            if (errno == EEXIST) epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev);
        }
        std::lock_guard<std::mutex> lk(epoll_mu_);
        fd2ch_[fd] = ch;
    }
    void UnregisterFd(int fd) {
        if (epoll_fd_ == -1 || fd < 0) return;

        {
            std::lock_guard<std::mutex> lk(epoll_mu_);
            // 为什么要先 erase(fd2ch_)？
            // Linux 下 close(fd) 会自动从 epoll 移除，
            // 但 fd 数字可能很快被复用。如果你 map 里还留着旧 fd → channel 的映射，
            // 后面新连接复用了同一个 fd，就会把数据派发到错误的 channel，
            // 出现非常诡异的 bug。所以必须清理映射。
            fd2ch_.erase(fd); 
        }
        epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    }
private:
    // 构造函数是 private 的，只能在类内部调用（我们只在 Instance() 里用）。
    // explicit 防止隐式转换（这儿其实影响不大，只是习惯）。
    explicit KrpcChannelPool(size_t pool_size) {
        if (pool_size == 0) pool_size = 1;

        // 提前为 vector 预留空间，避免 push_back 时反复扩容
        m_channels.reserve(pool_size);
        m_in_use.reserve(pool_size);

        // 循环创建 pool_size 条 KrpcChannel：
        for (size_t i = 0; i < pool_size; i++) {
            std::shared_ptr<KrpcChannel> ch = std::make_shared<KrpcChannel>(false);
            ch->SetManagedByPool(true);
            m_channels.push_back(ch);
            // 表示“初始状态下，这个连接是空闲的”。
            m_in_use.push_back(false);
        }
        // 超时线程
        timeout_thread_ = std::thread([this] () { TimeoutLoopAllChannels(); });
        KrpcLogger::INFO("[KrpcChannelPool] init pool, size = " + std::to_string(pool_size));
        
        epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epoll_fd_ == -1) KrpcLogger::ERROR("[KrpcChannelPool] epoll_create1 failed");
        else io_thread_ = std::thread([this] () { IoLoop(); });
    }
    ~KrpcChannelPool() {
        stop_timeout_.store(true, std::memory_order_relaxed);
        if (timeout_thread_.joinable())  timeout_thread_.join();

        stop_io_.store(true, std::memory_order_relaxed);
        if (io_thread_.joinable()) io_thread_.join();
        if (epoll_fd_ != -1) close(epoll_fd_);
    }
    void TimeoutLoopAllChannels() {
        while (!stop_timeout_.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            for (auto& ch : m_channels) {
                if (ch) ch->HandleTimeoutsOnce();
            }
        }
    }
    void IoLoop() {
        constexpr int kMaxEvents = 64;
        epoll_event events[kMaxEvents];

        while (!stop_io_.load(std::memory_order_relaxed)) {
            int n = epoll_wait(epoll_fd_, events, kMaxEvents, 50); // 50ms超时，方便退出
            if (n < 0) {
                if (errno == EINTR) continue;
                break;
            }
            for (int i = 0; i < n; i++) {
                int fd = events[i].data.fd;
                KrpcChannel* ch = nullptr;
                {
                    std::lock_guard<std::mutex> lk(epoll_mu_);
                    auto it = fd2ch_.find(fd);
                    if (it != fd2ch_.end()) ch = it->second;
                }
                if (!ch) continue;
                
                // 可读/异常都交给PumpRecvOnce/HandleConnectionBroken
                if (events[i].events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
                    // 先从epoll映射里去掉（避免fd复用产生错配）
                    UnregisterFd(fd);
                    ch->HandleConnectionBroken("[KrpcChannel][Epoll] connection broken");
                    continue;
                }
                if (events[i].events & EPOLLIN) {
                    if (!ch->PumpRecvOnce()) {
                        UnregisterFd(fd);
                        ch->HandleConnectionBroken("[KrpcChannel][Epoll] recv failed");
                    }
                }
            }
        }
    }

    std::vector<std::shared_ptr<KrpcChannel>> m_channels; // 连接数组
    std::vector<bool> m_in_use; // 对应下标是否被占用
    std::mutex m_mutex;
    std::condition_variable m_cv;
    // ================================
    std::thread timeout_thread_;
    std::atomic<bool> stop_timeout_{false};
    // ====================================
    int epoll_fd_ = -1;
    std::thread io_thread_;
    std::atomic<bool> stop_io_{false};
    // fd---->channel 映射（epool返回fd，我们要找到对应的channle）
    std::mutex epoll_mu_;
    std::unordered_map<int, KrpcChannel*> fd2ch_;
};

#endif