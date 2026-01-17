#include <memory>
#include <errno.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <arpa/inet.h>
#include <string>
#include <mutex> 
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <cstring>
#include <atomic>
#include <vector>
#include <fcntl.h>
#include <unistd.h>

#include "Krpcchannel.h"
#include "Krpcheader.pb.h"
#include "zookeeperutil.h"
#include "Krpcapplication.h"
#include "Krpccontroller.h"
#include "KrpcLogger.h"
#include "KrpcChannelPool.h"

std::mutex g_data_mutx;  // 全局互斥锁，用于保护共享数据的线程安全

// 全局
static ZkClient* GetGlobalZkClient() {
    static ZkClient client;
    static std::once_flag flag;

    std::call_once(flag, []() {
        // 只会在第一次调用GetGlobalZkClient时执行一次
        client.Start();
    });

    return &client;
}

// RPC调用的核心方法，负责将客户端的请求序列化并发送到服务端，同时接收服务端的响应
void KrpcChannel::CallMethod(const ::google::protobuf::MethodDescriptor *method,
                             ::google::protobuf::RpcController *controller,
                             const ::google::protobuf::Message *request,
                             ::google::protobuf::Message *response,
                             ::google::protobuf::Closure *done)
{
    auto* krpc_controller = dynamic_cast<Krpccontroller*>(controller);
    
    // ===================================改进===============================
    // 生成一个全局唯一的request_id（进程内自增即可）
    static std::atomic<uint32_t> s_next_req_id{1};
    uint32_t request_id = s_next_req_id.fetch_add(1, std::memory_order_relaxed);

    // 获取服务对象名和方法名
    const google::protobuf::ServiceDescriptor *sd = method->service();
    service_name = sd->name();  // 服务名
    method_name = method->name();  // 方法名

    auto fail_fast = [&] (const std::string& err) {
        KrpcLogger::ERROR(err);
        if (krpc_controller) {
            krpc_controller->SetFailed(err);
        }
        if (done) {
            done->Run();
        }
    };

    if (!EnsureConnected(service_name, method_name, krpc_controller)) {
        fail_fast("[KrpcChannel][CallMethod] EnsureConnected failed");
        return;
    }
    // 将请求参数序列化为字符串，并计算其长度
    uint32_t args_size{};
    std::string args_str;
    if (request->SerializeToString(&args_str)) {  // 序列化请求参数
        args_size = args_str.size();  // 获取序列化后的长度
    } else {
        fail_fast("[KrpcChannel][CallMethod] serialize request fail");
        return;
    }

    // 定义RPC请求的头部信息
    Krpc::RpcHeader krpcheader;
    krpcheader.set_service_name(service_name);  // 设置服务名
    krpcheader.set_method_name(method_name);  // 设置方法名
    krpcheader.set_args_size(args_size);  // 设置参数长度
    krpcheader.set_request_id(request_id);

    // 将RPC头部信息序列化为字符串，并计算其长度
    uint32_t header_size = 0;
    std::string rpc_header_str;
    if (krpcheader.SerializeToString(&rpc_header_str)) {  // 序列化头部信息
        header_size = rpc_header_str.size();  // 获取序列化后的长度
    } else {
        fail_fast("[KrpcChannel][CallMethod] serialize rpc header error!");
        return;
    }

    // 将头部长度和头部信息拼接成完整的RPC请求报文
    std::string send_rpc_str;
    {
        google::protobuf::io::StringOutputStream string_output(&send_rpc_str);
        google::protobuf::io::CodedOutputStream coded_output(&string_output);
        coded_output.WriteVarint32(static_cast<uint32_t>(header_size));  // 写入头部长度
        coded_output.WriteString(rpc_header_str);  // 写入头部信息
    }
    send_rpc_str += args_str;  // 拼接请求参数

    // 为这次调用准备 PendingCall
    auto call = std::make_shared<PendingCall>();
    call->response   = response;
    call->controller = krpc_controller;
    // ===================改进===============================
    auto t = KrpcApplication::GetInstance().GetConfig().Load("rpctimeoutms");
    call->start = std::chrono::steady_clock::now();
    call->timeout_ms = t.empty() ? 3000 : std::stoi(t);

    if (done != nullptr) {
        call->done = done;
        call->use_callback = true;
    }

    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        pending_calls_.emplace(request_id, call);
    }
    // 7. 尝试发送（最多两次）
    bool send_ok = false;
    for (int attempt = 0; attempt < 2; ++attempt) {
        if (attempt == 1) {
            ForceCloseAndJoinRecv();
            if (!EnsureConnected(service_name, method_name, krpc_controller)) break;
        }

        // 发送（加锁，避免多个线程拼在一起）
        std::lock_guard<std::mutex> send_lock(send_mutex_);
        {
            if (!sendAll(send_rpc_str.data(), send_rpc_str.size())) {
                KrpcLogger::ERROR("[KrpcChannel][CallMethod] sendAll error, attempt = "
                                    + std::to_string(attempt));
                
                ForceCloseAndJoinRecv();
                continue;
            }
        }
        send_ok = true;
        // 发送成功就跳出重试循环
        break;
    }

    if (!send_ok) {
        // 发送最终失败，移除 pending，并设置错误
        {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            pending_calls_.erase(request_id);
        }
        if (krpc_controller) {
            krpc_controller->SetFailed("[KrpcChannel][CallMethod] sendAll failed after retry");
        }

        if (call->use_callback && call->done) call->done->Run();

        return;
    }
    // =====================================接收==================================================

    // 如果是异步调用（用户提供了 done），那到这里就可以直接返回了
    if (call->use_callback && call->done) return;

    // 1.先读取4字节[4B request_id][4B body_len]
    // 走到这里说明请求已经成功发出，开始等待响应
    {
        std::unique_lock<std::mutex> lk(call->mtx);
        call->cv.wait(lk, [&call]() { return call->finished; });
    }

    // 等待结束，查看结果
    if (!call->ok) {
        std::string err = call->error.empty()
            ? "[KrpcChannel][CallMethod] unknown recv error"
            : call->error;

        KrpcLogger::ERROR(err);
        if (krpc_controller) {
            krpc_controller->SetFailed(err);
        }
        return;
    }
    // 正常情况：response 已经在 RecvLoop 里 ParseFromArray 过了
    // CallMethod 直接 return 即可
    return;
}

bool KrpcChannel::EnsureConnected(const std::string& service_name,
                                    const std::string& method_name,
                                    Krpccontroller* krpc_controller) {

    if (m_clientfd != -1) {
        return true;
    }

    // 使用全局唯一的ZkClient
    ZkClient* zkCli = GetGlobalZkClient();

    // 查询serivce/method对应的ip，port
    std::string host_data = QueryServiceHost(zkCli, service_name, method_name, m_idx);
    if (host_data.empty()) {
        if (krpc_controller) {
            krpc_controller->SetFailed("[KrpcChannel][EnsureConnected] service host not found");
        }
        KrpcLogger::ERROR("[KrpcChannel][EnsureConnected] service host not found");
        return false;
    }

    m_ip = host_data.substr(0, m_idx);
    KrpcLogger::INFO("ip: " + m_ip);

    m_port = atoi(host_data.substr(m_idx + 1, host_data.size() - m_idx).c_str());
    KrpcLogger::INFO("port: " + std::to_string(m_port));

    // 尝试连接服务器
    auto rt = newConnect(m_ip.c_str(), m_port);
    if (!rt) {
        KrpcLogger::ERROR("[KrpcChannel][EnsureConnected] connect server error");
        if (krpc_controller) {
            krpc_controller->SetFailed("[KrpcChannel][EnsureConnected] connect server error");
        }
        return false;
    }
    return true;
}

bool KrpcChannel::sendAll(const char* data, size_t len) {
    size_t totalSent = 0;

    while (totalSent < len) {
        ssize_t n = send(m_clientfd, data + totalSent, len - totalSent, 0);
        if (n < 0) {
            if (errno == EINTR) {
                // 被信号中断
                continue;
            }

            char errtxt[512] = {};
            char* msg = strerror_r(errno, errtxt, sizeof(errtxt));
            KrpcLogger::ERROR("[KrpcChannel][sendAll] send error: " + std::string(msg));
            return false;
        } 
        if (n == 0) {
            // 理论上send返回0 很少见，偶遇就认为有问题
            KrpcLogger::ERROR("[KrpcChannel][sendAll] send returned 0");
            return false;
        }

        totalSent += static_cast<size_t>(n);
    }
    return true;
}

void KrpcChannel::RecvLoop() {
    bool error = false;  // 标记当前连接是否出了致命错误
    // 循环推进收包：PumpRecvOnce 负责读/切包/派发
    while (!stop_recv_.load(std::memory_order_relaxed)) {
        int fd = -1;
        {
            // 读取fd用conn_mutex, 避免和关闭/重连并发打架
            // 你之前修过 Bad file descriptor，根因就是 “别的线程关了 fd，
            // recv 线程还在用”。这里的策略是：每次循环先拿锁看 m_clientfd 是否还有效
            // 无效就退出,这样不会用一个已经被置 -1 的 fd 去读。
            std::lock_guard<std::mutex> lk(conn_mutex_);
            fd = m_clientfd;
        }
        if (fd == -1) break; // 没链接就退出

        // PumpRecvOnce：true = 正常（可能没数据）， false = 连接断开/致命错误
        if (!PumpRecvOnce()) {
            error = true;
            break;
        }

        // 重要：PumpRecvOnce是非阻塞的，如果没有数据就很快返回
        // 因为 PumpRecvOnce 是非阻塞读：当 socket 没数据时它会立刻返回 true（EAGAIN），
        // 如果你不 sleep，while 会疯狂空转吃满 CPU。
        // 1ms 是为了防止空转。（后面我们做真正的 poll/epoll 之后，这个 sleep 就会被移除。）
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (error) {
        // HandleConnectionBroken(error);
    }
}

bool KrpcChannel::PumpRecvOnce() {
    //  
    int fd = -1;
    {
        std::lock_guard<std::mutex> lk(conn_mutex_);
        fd = m_clientfd;
    }
    if (fd == -1 || stop_recv_.load(std::memory_order_relaxed)) {
        return true; // 主动关闭/还没连接好，不算致命错误
    }
    // 1.先把socket里面“当前能读到的数据”尽量读出来，append到inbuf_
    for (; ; ) {
        char tmp[4096];
        // MSG_DONTWAIT：让 recv 变成“现在没数据就立刻返回”，不会把线程卡住。
        ssize_t n = ::recv(fd, tmp, sizeof(tmp), MSG_DONTWAIT);
        if (n > 0) {
            inbuf_.append(tmp, tmp + n);
            continue;
        }

        if (n == 0) return false;

        // n < 0
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break; // 现在没数据进入解析阶段
        return false;
    }

    // 2尝试从inbuf_中切出完整包，可能一次切出多个
    while (true) {
        if (expected_body_len_ == 0) {
            if (inbuf_.size() < 8) return true;

            uint32_t req_id_net = 0, len_net = 0;
            std::memcpy(&req_id_net, inbuf_.data(), 4);
            std::memcpy(&len_net, inbuf_.data() + 4, 4);

            expected_req_id_ = ntohl(req_id_net);
            expected_body_len_ = ntohl(len_net);

            // 丢掉header
            inbuf_.erase(0, 8);
            if (expected_body_len_ == 0) return false; // 协议异常
        }

        // 已知body长度：看看缓存够不够
        if (inbuf_.size() < expected_body_len_) return true;

        std::string body = inbuf_.substr(0, expected_body_len_);
        inbuf_.erase(0, expected_body_len_);

        uint32_t req_id = expected_req_id_;
        expected_req_id_ = 0;
        expected_body_len_ = 0;

        // 3.派发:根据req_id找到pendingCall，Parse response，notify/ callback
        std::shared_ptr<PendingCall> call;
        {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            auto it = pending_calls_.find(req_id);
            if (it != pending_calls_.end()) {
                call = it->second;
                pending_calls_.erase(it);
            } else continue;
        }

        bool parse_ok = call->response->ParseFromArray(body.data(), (int)body.size());
        google::protobuf::Closure* done = nullptr;
        {
            std::lock_guard<std::mutex> lk(call->mtx);
            call->ok = parse_ok;
            call->finished = true;
            if (!parse_ok) {
                call->error = "[KrpcChannel][PumpRecvOnce] ParseFromArray failed!";
                if (call->controller) call->controller->SetFailed(call->error);
            }
            if (call->use_callback) done = call->done;
        }
        if (call->use_callback && done) done->Run();
        else call->cv.notify_one();
        // 继续while 看inbuf_里面是不是还有下一包
    }
}

void KrpcChannel::HandleConnectionBroken(const std::string& why) {
    // 1.拿出所有pending
    std::vector<std::shared_ptr<PendingCall>> calls;
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        calls.reserve(pending_calls_.size());
        for (auto& kv : pending_calls_) calls.push_back(kv.second);
        pending_calls_.clear();
    }

    // 2.锁外通知失败
    for (auto& call : calls) {
        google::protobuf::Closure* done = nullptr;
        {
            std::lock_guard<std::mutex> lk(call->mtx);
            call->ok = false;
            call->finished = true;
            call->error = why;
            if (call->controller) call->controller->SetFailed(call->error);
            if (call->use_callback) done = call->done;
        }
        if (call->use_callback && done) done->Run();
        else call->cv.notify_one();
    }

    // 3.关闭连接
    stop_recv_.store(true, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(conn_mutex_);
        if (m_clientfd != -1) {
            shutdown(m_clientfd, SHUT_RDWR);
            close(m_clientfd);
            m_clientfd = -1;
        }
    }
}

// 创建新的socket连接
bool KrpcChannel::newConnect(const char *ip, uint16_t port) {
    // 如果已经有连接了，直接复用，不要重复连
    int old_fd = -1;
    {
        std::lock_guard<std::mutex> lk(conn_mutex_);
        old_fd = m_clientfd;
        m_clientfd = -1;
    }
    // 1) 先清理旧连接/旧线程（重连场景）
    stop_recv_.store(true);

    if (old_fd != -1) {
        if (managed_by_pool_) {
            KrpcChannelPool::Instance().UnregisterFd(old_fd);
        }
        shutdown(old_fd, SHUT_RDWR);
        close(old_fd);
    }
    // 如果之前有 RecvLoop 线程已经跑完了，这里先 join 一下旧线程
    // （第一次进来 joinable() 是 false，不会进来）
    if (recv_thread_.joinable()) {
        recv_thread_.join();
    }

    // 创建socket
    int clientfd = socket(AF_INET, SOCK_STREAM, 0);
    if (-1 == clientfd) {
        char errtxt[512] = {0};
        char *msg = strerror_r(errno, errtxt, sizeof(errtxt));
        KrpcLogger::ERROR("[KrpcChannel][newConnect] connectv error:" + std::string(msg));// 打印错误信息
        return false;
    }

    // 开启SO_KEEPALIVE，防止长时间空闲被中间设备断开
    int optval = 1;
    if (setsockopt(clientfd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof(optval)) == -1) {
        char errtxt[512] = {0};
        char *msg = strerror_r(errno, errtxt, sizeof(errtxt));
        KrpcLogger::ERROR("[KrpcChannel][newConnect] setsocket SO_KEEPALIVE error:" + std::string(msg));
        // 一般来说，失败也不至于不能用连接，所以这里我们不return
    }

#ifdef __linux__
    int keepIdle = 300;
    
    setsockopt(clientfd, IPPROTO_TCP, TCP_KEEPIDLE, &keepIdle, sizeof(keepIdle));
#endif
    // 设置服务器地址信息
    struct sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;  // IPv4地址族
    server_addr.sin_port = htons(port);  // 端口号
    server_addr.sin_addr.s_addr = inet_addr(ip);  // IP地址

    // 尝试连接服务器
    if (-1 == connect(clientfd, (struct sockaddr *)&server_addr, sizeof(server_addr))) {
        close(clientfd);  // 连接失败，关闭socket

        char errtxt[512] = {0};
        char *msg = strerror_r(errno, errtxt, sizeof(errtxt));
        KrpcLogger::ERROR("[KrpcChannel][newConnect] connectv error:" + std::string(msg));// 打印错误信息
        return false;
    }
    m_clientfd = clientfd;  // 保存socket文件描述符

    // 设置非阻塞（epoll + 非阻塞是常规组合）
    int flags = fcntl(m_clientfd, F_GETFL, 0);
    if (flags != -1) fcntl(m_clientfd, F_SETFL, flags | O_NONBLOCK);
    // 3) 写回 fd
    {
        std::lock_guard<std::mutex> lk(conn_mutex_);
        m_clientfd = clientfd;
    }
    // 启动接收线程
    stop_recv_.store(false, std::memory_order_relaxed);
    if (managed_by_pool_) {
        // // ✅ 不启动 recv_thread_ managed_by_pool_=true → “epoll 接管模式”
        KrpcChannelPool::Instance().RegisterFd(m_clientfd, this);
    } else {
        if (!recv_thread_.joinable()) 
            recv_thread_ = std::thread(&KrpcChannel::RecvLoop, this);
    }
    return true;
}

void KrpcChannel::ForceCloseAndJoinRecv() {
    int fd = -1;
    {   // 1) 先拿到 fd，并把 stop_recv_ 置 true
        std::lock_guard<std::mutex> lk(conn_mutex_);
        fd = m_clientfd;
        stop_recv_.store(true);
    }

    // 2) 用 shutdown 唤醒正在阻塞 recv() 的线程（这一步很关键）
    if (fd != -1) shutdown(fd, SHUT_RDWR);

    // 3) 等待接收线程退出（确保它不再recv）
    if (recv_thread_.joinable()) recv_thread_.join();

    // 4) 最后再close 避免recv线程拿着被close的fd
    {
        std::lock_guard<std::mutex> lk(conn_mutex_);
        if (m_clientfd != -1) {
            close(m_clientfd);
            m_clientfd = -1;
        }
    }
}

void KrpcChannel::HandleTimeoutsOnce() {
    using namespace std::chrono;
    
    const auto now = steady_clock::now();
    std::vector<std::shared_ptr<PendingCall>> expired;

    // 锁内找出超时的call
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        for (auto it = pending_calls_.begin(); it != pending_calls_.end(); ) {
            auto& call = it->second;
            if (call->timeout_ms > 0 && duration_cast<milliseconds>(now - 
                call->start).count() > call->timeout_ms) {
                    expired.push_back(call);
                    it = pending_calls_.erase(it);
            } else {
                ++it;
            }
        }
    }

    // 锁外通知
    for (auto& call : expired) {
        google::protobuf::Closure* done = nullptr;
        {
            std::lock_guard<std::mutex> lk(call->mtx);
            call->ok = false;
            call->finished = true;
            call->error = "[KrpcChannel][Timeout] request timeout";
            if (call->controller) call->controller->SetFailed(call->error);
            if (call->use_callback) done = call->done;
        }
        if (call->use_callback && done) done->Run();
        else call->cv.notify_one();
    }
}

// 从ZooKeeper查询服务地址
std::string KrpcChannel::QueryServiceHost(ZkClient *zkclient, std::string service_name, std::string method_name, int &idx) {
    // 构造ZooKeeper路径
    std::string method_path = "/" + service_name + "/" + method_name; 

    // 从ZooKeeper获取数据 hosts 例子：取所有实例节点名：["instance-0000000001", "instance-0000000002", ...]
    std::vector<std::string> children;
    {
        std::unique_lock<std::mutex> lock(g_data_mutx);
        children = zkclient->GetChildren(method_path.c_str());
    }
    
    // 如果没有任何实例，就返回空字符串，表示“找不到服务”。
    if (children.empty()) {
        KrpcLogger::ERROR(std::string(method_path) + " [KrpcChannel][QueryServiceHost] no provider exists!");
        return ""; 
    }
    
    // 2) 定义一个全局轮询计数器（只初始化一次）。
    static std::atomic<uint64_t> rr{0};
    // fetch_add(1)：原子地拿到“旧值”，并把 rr 加 1。
    // relaxed：我们只需要“原子自增不乱”，不需要更强内存序，性能更好。
    // % hosts.size()：把计数映射到 [0, hosts.size()-1]，实现轮询。
    uint64_t pick = rr.fetch_add(1, std::memory_order_relaxed) % children.size();
    std::string child = children[pick];

    // 3) 去读child的data，拿到真正的IP：port
    std::string node_path = method_path + "/" + child;
    std::string host = zkclient->GetData(node_path.c_str());
    if (host.empty()) {
        KrpcLogger::ERROR(std::string(node_path) + " [KrpcChannel][QueryServiceHost] GetData failed!");
        return "";
    }
    // LOG(INFO) << "[LB] pick child=" << child;
    // LOG(INFO) << "[LB] host data=" << host;

    // 找到冒号位置，为后面拆分做准备：
    // ip = host.substr(0, idx)
    // port = host.substr(idx+1)
    auto pos = host.find(":");  // 查找IP和端口的分隔符
    if (pos == std::string::npos) {  // 如果分隔符不存在
        KrpcLogger::ERROR(std::string(method_path) + " [KrpcChannel][QueryServiceHost] address is invalid!");  // 记录错误日志
        return "";
    }
    idx = static_cast<int>(pos);

    return host;  // 返回服务地址
}

// 构造函数，支持延迟连接
KrpcChannel::KrpcChannel(bool use_zk) : m_clientfd(-1), m_idx(0), m_use_zk(use_zk) {}

bool KrpcChannel::IsHealthy() const {
    return m_clientfd != -1;
}

KrpcChannel::~KrpcChannel() {
    stop_recv_.store(true);
    
    if (m_clientfd != -1) {
        // 尝试唤醒recv
        shutdown(m_clientfd, SHUT_RDWR);
        close(m_clientfd);
        m_clientfd = -1;
    }
    if (recv_thread_.joinable()) recv_thread_.join();

    // stop_timeout_.store(true);
    // if (timeout_thread_.joinable()) timeout_thread_.join();
}
