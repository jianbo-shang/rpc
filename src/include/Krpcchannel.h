#ifndef _Krpcchannel_h_
#define _Krpcchannel_h_
// 此类是继承自google::protobuf::RpcChannel
// 目的是为了给客户端进行方法调用的时候，统一接收的
#include <google/protobuf/service.h>
#include <unordered_map>
#include <condition_variable>
#include <thread>
#include <atomic>
#include <chrono>

#include "zookeeperutil.h"
#include "Krpccontroller.h"

class KrpcChannel : public google::protobuf::RpcChannel {
public:
    KrpcChannel(bool use_zk = true);
    virtual ~KrpcChannel();

    void CallMethod(const ::google::protobuf::MethodDescriptor *method,
                    ::google::protobuf::RpcController *controller,
                    const ::google::protobuf::Message *request,
                    ::google::protobuf::Message *response,
                    ::google::protobuf::Closure *done) override; // override可以验证是否是虚函数
    bool newConnect(const char *ip, uint16_t port);
    std::string QueryServiceHost(ZkClient *zkclient, 
                                 std::string service_name, 
                                 std::string method_name, 
                                 int &idx);

    bool sendAll(const char* data, size_t len);  // 新增

    // 新增：简单健康检查接口
    bool IsHealthy() const;

    // 新增：封装连接/重连逻辑
    bool EnsureConnected(const std::string& service_name,
                         const std::string& method_name,
                         Krpccontroller* controller);

    // 新增
    void RecvLoop();

    // =====================================
    void HandleTimeoutsOnce();

    // 非阻塞地推进一次收包：
    // - 读 socket -> append 到 inbuf_
    // - 如果 inbuf_ 够一个完整包，就解析并派发（可能派发多个包）
    // 返回：true 表示“没遇到致命错误”，false 表示连接坏了（应断开）
    bool PumpRecvOnce();

    // 连接断开致命错误时，清空pending_calls，并通知失败，然后关闭fd
    void HandleConnectionBroken(const std::string& why);

    // ==============================
    void SetManagedByPool(bool v) {
        managed_by_pool_ = v;
    }
private:
    int m_clientfd; // 存放客户端套接字
    std::string service_name;
    std::string m_ip;
    uint16_t m_port;
    std::string method_name;
    int m_idx; // 用来划分服务器ip和port的下标
    
    bool m_use_zk;
    //=====================================改进===============================
    // =====================用于多路复用的结构 ======================
    struct PendingCall {
        google::protobuf::Message* response = nullptr;
        Krpccontroller* controller = nullptr;
        // ===============改进===============================
        google::protobuf::Closure* done = nullptr;
        bool use_callback = false;
    
        std::string error;
        bool finished = false;
        bool ok = false;

        std::mutex mtx;
        std::condition_variable cv;
        // =========================== 改进===========================
        std::chrono::steady_clock::time_point start;
        uint32_t timeout_ms = 0;
    };

    // 所有正在进行中的调用：request_id -> PendingCall
    std::mutex pending_mutex_;
    std::unordered_map<uint32_t, std::shared_ptr<PendingCall>> pending_calls_;
    
    // 保护连接
    std::mutex conn_mutex_;
    void ForceCloseAndJoinRecv();

    // 发送互斥：保证多线程send不会把数据柔和在一起
    std::mutex send_mutex_;

    // 接收线程
    std::thread recv_thread_;
    std::atomic<bool> stop_recv_{false};

    //================================
    // 接收缓存
    std::string inbuf_;
    uint32_t expected_body_len_ = 0;
    uint32_t expected_req_id_ = 0;

    // ===========================
    bool managed_by_pool_ = false;
};
#endif
