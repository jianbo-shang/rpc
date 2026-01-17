#include <atomic>
#include <thread>
#include <chrono>
#include <vector>
#include <mutex>

#include "Krpcapplication.h"
#include "../user.pb.h"
#include "Krpccontroller.h"
#include "KrpcLogger.h"
#include "KrpcChannelPool.h"



class ClientDone : public google::protobuf::Closure {
public:
    ClientDone(Krpccontroller* c,
               Kuser::LoginResponse* r,
               std::atomic<int>* succ,
               std::atomic<int>* fail,
               std::atomic<int>* pending,
               std::condition_variable* cv)
        : controller_(c), response_(r),
          succ_(succ), fail_(fail), pending_(pending), cv_(cv) {}

    void Run() override {
        if (controller_->Failed()) {
            (*fail_)++;
        } else {
            if (response_->result().errcode() == 0) (*succ_)++;
            else (*fail_)++;
        }

        // pending--，如果归零则唤醒等待线程
        if (pending_->fetch_sub(1) == 1) {
            cv_->notify_one();
        }

        delete controller_;
        delete response_;
        delete this;
    }

private:
    Krpccontroller* controller_;
    Kuser::LoginResponse* response_;
    std::atomic<int>* succ_;
    std::atomic<int>* fail_;
    std::atomic<int>* pending_;
    std::condition_variable* cv_;
};

// 发送 RPC 请求的函数，模拟客户端调用远程服务
void send_request(int thread_id, std::atomic<int> &success_count, std::atomic<int> &fail_count,int requests_per_thread) {
    // 创建一个 UserServiceRpc_Stub 对象，用于调用远程的 RPC 方法
    // new KrpcChannel(false) → 每个线程会 new 一个对象，但没有 delete（小泄漏，虽然问题不大）；
    // 更重要的是，我们想要明确地、显式地“一线程一连接”。
    // Kuser::UserServiceRpc_Stub stub(new KrpcChannel(false));
    // ==============================================改进========================================
    // 每个线程一个独立的 KrpcChannel（长连接）
    // thread_local KrpcChannel channel(false);
    // // 让 stub 使用这个 channel（注意这里不再 new）
    // Kuser::UserServiceRpc_Stub stub(&channel);
    //=========================================改进=======================================
    // 1.先“借”一条连接出来
    KrpcChannelPool& pool = KrpcChannelPool::Instance();
    std::shared_ptr<KrpcChannel> channel = pool.Acquire();
    // 2.用这条连接构造stub
    Kuser::UserServiceRpc_Stub stub(channel.get());
    
    // 设置 RPC 方法的请求参数
    Kuser::LoginRequest request;
    request.set_name("zhangsan");  // 设置用户名
    request.set_pwd("123456");    // 设置密码

    // 定义 RPC 方法的响应参数
    Kuser::LoginResponse response;
    Krpccontroller controller;  // 创建控制器对象，用于处理 RPC 调用过程中的错误
    for (int i = 0; i < requests_per_thread; ++i) {
        //==============================================改进================================================
        // ⭐ 每次调用前重置 controller（非常重要）
        controller.Reset();

        // 调用远程的 Login 方法
        stub.Login(&controller, &request, &response, nullptr);

        // 检查 RPC 调用是否成功
        if (controller.Failed()) {  // 如果调用失败
            KrpcLogger::ERROR(controller.ErrorText());// 打印错误信息
            fail_count++;  // 失败计数加 1
            continue;
        } else {  // 如果调用成功
            if (int{} == response.result().errcode()) {  // 检查响应中的错误码
                // KrpcLogger::INFO("[Client][send_request] rpc login rsponse success:" + response.success());// 打印成功信息
                success_count++;  // 成功计数加 1
            } else {  // 如果响应中有错误
                KrpcLogger::ERROR("[Client][send_request] rpc login response error:" + response.result().errmsg());// 打印错误信息
                fail_count++;  // 失败计数加 1
            }
        }
    }
    pool.Release(channel);
}

void send_request_async(int thread_id, std::atomic<int>& success_count, 
                        std::atomic<int>& fail_count,
                        int request_per_thread) {
    // 从连接池里拿出一个连接，
    KrpcChannelPool& pool = KrpcChannelPool::Instance();
    std::shared_ptr<KrpcChannel> channel = pool.Acquire();
    // stub 里面只保存一个 RpcChannel* 指针；真正的网络收发都在 KrpcChannel::CallMethod() 里
    Kuser::UserServiceRpc_Stub stub(channel.get());

    // 发送请求准备 序列化后立刻送出去（栈对象没问题）
    Kuser::LoginRequest request;
    request.set_name("zhangsan");
    request.set_pwd("123456");

    // 记录当前对象还有多少个请求没完成
    std::atomic<int> pending(0);
    std::mutex mu;
    std::condition_variable cv;

    for (int i = 0; i < request_per_thread; i++) {
        auto* controller = new Krpccontroller();
        auto* response = new Kuser::LoginResponse();

        // pending.fetch_add(1);（未完成请求 +1） 与ClientDone里面的pending_->fetch_sub(1)相对应
        // 当最后一个请求完成时 == 1 表示减1前值为1，就会触发条件变量，这种涉及保证所有异步请求何时全部完成
        pending.fetch_add(1);
        // 这里都new是因为是异步请求，回调时需要仍然活着
        auto* done = new ClientDone(controller, response, &success_count,
                                    &fail_count, & pending, &cv);
        stub.Login(controller, &request, response, done);
    }

    // 只有当所有请求都回调并把 pending-- 到 0，线程才继续往下走
    std::unique_lock<std::mutex> lk(mu);
    cv.wait(lk, [&pending] { return pending.load() == 0; });
    // 归还连接
    pool.Release(channel);
}

int main(int argc, char **argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 0;
    FLAGS_alsologtostderr = 0;
    FLAGS_log_dir = "../logs";   // ★★★ 指定日志目录
    // 初始化 RPC 框架，解析命令行参数并加载配置文件
    KrpcApplication::Init(argc, argv);

    // 创建日志对象
    KrpcLogger logger("MyRPC");

    // 启动并发压测线程
    const int thread_count =10;       // 并发线程数
    const int requests_per_thread = 10000; // 每个线程发送的请求数

    std::vector<std::thread> threads;  // 存储线程对象的容器
    std::atomic<int> success_count(0); // 成功请求的计数器
    std::atomic<int> fail_count(0);    // 失败请求的计数器

    auto start_time = std::chrono::high_resolution_clock::now();  // 记录测试开始时间

    // 启动多线程进行并发测试
    for (int i = 0; i < thread_count; i++) {
        threads.emplace_back([argc, argv, i, &success_count, &fail_count, requests_per_thread]() {  
                send_request_async(i, success_count, fail_count,requests_per_thread);  // 每个线程发送指定数量的请求
        });
    }

    // 等待所有线程执行完毕
    for (auto &t : threads) {
        t.join();
    }

    auto end_time = std::chrono::high_resolution_clock::now();  // 记录测试结束时间
    std::chrono::duration<double> elapsed = end_time - start_time;  // 计算测试耗时

    // 输出统计结果
    LOG(INFO) << "Total requests: " << thread_count * requests_per_thread;  // 总请求数
    LOG(INFO) << "Success count: " << success_count;  // 成功请求数
    LOG(INFO) << "Fail count: " << fail_count;  // 失败请求数
    LOG(INFO) << "Elapsed time: " << elapsed.count() << " seconds";  // 测试耗时
    LOG(INFO) << "QPS: " << (thread_count * requests_per_thread) / elapsed.count();  // 计算 QPS（每秒请求数）

    // std::cout << "Press Enter to exit..." << std::endl;
    // std::cin.get();

    return 0;
}