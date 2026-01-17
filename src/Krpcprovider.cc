#include <google/protobuf/io/coded_stream.h>

#include "KrpcThreadPool.h"
#include "Krpcprovider.h"
#include "Krpcapplication.h"
#include "Krpcheader.pb.h"
#include "KrpcLogger.h"

// 专门用于发送响应的Closure回调类
// 业务线程里调用 done->Run()  Run() 里只做一件事：调用 SendRpcResponseInLoop，把发包丢给 IO 线程
class RpcDone : public google::protobuf::Closure {
public:
    RpcDone(KrpcProvider* provider, const muduo::net::TcpConnectionPtr& conn,
            google::protobuf::Message* response, uint32_t request_id)
            : provider_(provider),
            conn_(conn),
            response_(response),
            request_id_(request_id) {}

    void Run() override {
        // 这里通常在业务线程中被调用
        // 我们只是负责把发送动作丢回IO线程
        provider_->SendRpcResponseInLoop(conn_, response_, request_id_);
        
        // 自己的生命周期自己管理，
        delete this;
    }
private:
    KrpcProvider* provider_;
    muduo::net::TcpConnectionPtr conn_;
    google::protobuf::Message* response_;
    uint32_t request_id_;
};

// 注册服务对象及其方法，以便服务端能够处理客户端的RPC请求
void KrpcProvider::NotifyService(google::protobuf::Service *service) {
    // 服务端需要知道客户端想要调用的服务对象和方法，
    // 这些信息会保存在一个数据结构（如 ServiceInfo）中。
    ServiceInfo service_info;

    // 参数类型设置为 google::protobuf::Service，是因为所有由 protobuf 生成的服务类
    // 都继承自 google::protobuf::Service，这样我们可以通过基类指针指向子类对象，
    // 实现动态多态。

    // 通过动态多态调用 service->GetDescriptor()，
    // GetDescriptor() 方法会返回 protobuf 生成的服务类的描述信息（ServiceDescriptor）。
    const google::protobuf::ServiceDescriptor *psd = service->GetDescriptor();

    // 通过 ServiceDescriptor，我们可以获取该服务类中定义的方法列表，
    // 并进行相应的注册和管理。

    // 获取服务的名字
    std::string service_name = psd->name();
    // 获取服务端对象service的方法数量
    int method_count = psd->method_count();

    // 打印服务名
    // KrpcLogger::INFO("[KrpcProvider][NotifyService] service_name = " + service_name);
    // 遍历服务中的所有方法，并注册到服务信息中
    for (int i = 0; i < method_count; ++i) {
        // 获取服务中的方法描述
        const google::protobuf::MethodDescriptor *pmd = psd->method(i);
        std::string method_name = pmd->name();
        // KrpcLogger::INFO("[KrpcProvider][NotifyService] method_name = " + method_name);
        service_info.method_map.emplace(method_name, pmd);  // 将方法名和方法描述符存入map
    }
    service_info.service = service;  // 保存服务对象
    service_map.emplace(service_name, service_info);  // 将服务信息存入服务map
}

// 启动RPC服务节点，开始提供远程网络调用服务
void KrpcProvider::Run() {
    // 读取配置文件中的RPC服务器IP和端口
    std::string ip = KrpcApplication::GetInstance().GetConfig().Load("rpcserverip");
    int port = atoi(KrpcApplication::GetInstance().GetConfig().Load("rpcserverport").c_str());

    // 使用muduo网络库，创建地址对象
    muduo::net::InetAddress address(ip, port);
    // 创建TcpServer对象
    std::shared_ptr<muduo::net::TcpServer> server = std::make_shared<muduo::net::TcpServer>(&event_loop, address, "KrpcProvider");

    // 绑定连接回调和消息回调，分离s网络连接业务和消息处理业务
    server->setConnectionCallback(std::bind(&KrpcProvider::OnConnection, this, std::placeholders::_1));
    server->setMessageCallback(std::bind(&KrpcProvider::OnMessage, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));

    // 设置muduo库的线程数量
    server->setThreadNum(4);

    // 将当前RPC节点上要发布的服务全部注册到ZooKeeper上，让RPC客户端可以在ZooKeeper上发现服务
    ZkClient zkclient;
    zkclient.Start();  // 连接ZooKeeper服务器
    // service_name为永久节点，method_name为临时节点
    for (auto &sp : service_map) {
        // service_name 在ZooKeeper中的目录是"/"+service_name
        std::string service_path = "/" + sp.first;
        zkclient.Create(service_path.c_str(), nullptr, 0);  // 创建服务节点
        for (auto &mp : sp.second.method_map) {
            std::string method_path = service_path + "/" + mp.first;
            zkclient.Create(method_path.c_str(), nullptr, 0); // 持久节点
            
            // 吧IP：port写道data里面
            std::string data = ip + ":" + std::to_string(port);

            // 用sequential临时节点：路径自动变成instance-000000x
            std::string instance_path = method_path + "/instance-";
            zkclient.Create(instance_path.c_str(), data.c_str(), data.size(), 
                            ZOO_EPHEMERAL | ZOO_SEQUENCE);
        }
    }

    // RPC服务端准备启动，打印信息
    KrpcLogger::INFO("[KrpcProvider][Run] RpcProvider start service at ip: " + ip + "port:" + std::to_string(port));

    // 启动网络服务
    server->start();
    event_loop.loop();  // 进入事件循环
}

// 连接回调函数，处理客户端连接事件
void KrpcProvider::OnConnection(const muduo::net::TcpConnectionPtr &conn) {
    if (!conn->connected()) {
        // 如果连接关闭，则断开连接
        conn->shutdown();
    }
}

// 消息回调函数，处理客户端发送的RPC请求
void KrpcProvider::OnMessage(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *buffer, 
                                muduo::Timestamp receive_time) {
    
    
    // 我们可能一次收到多条消息，所以用 while 循环反复解析
    while (true) {
        // 当前缓冲区还剩多少字节可以读取
        int readable = buffer->readableBytes();
        if (readable == 0) break;

        // 用CodeInputStream 从buffer 的内存中解析varint32 + header
        typedef ::google::protobuf::uint8 uint8;
        // 调用某个缓冲区对象的 peek() 方法，指向当前可读区域的起始地址
        const uint8* data = reinterpret_cast<const uint8*>(buffer->peek());
        // 用于从内存缓冲区读取和解析 Protocol Buffers 编码的数据
        // 内部维护一个“当前位置指针” 每调用一次 ReadXXX，内部就向前移动
        google::protobuf::io::CodedInputStream cis(data, readable);

        // 1、先读出header_size（varint32），它本身是不定的（1-5字节）
        uint32_t header_size = 0;
        if (!cis.ReadVarint32(&header_size)) break;

        // varint32 本身占用了多少字节
        // 刚刚调用了 ReadVarint32(&header_size)，这个指针向前走了若干字节（1~5 字节）
        // 为了读出 header_size 这个值，一共消费了多少字节
        // 假设 header_size 很小，比如 20，它编码成 varint 只用 1 个字节，那么：
        // varint_len == 1
        // buffer->peek() 指向 varint32 开头
        // buffer->peek() + varint_len 就正好指向 header 的起始位置
        int varint_len = cis.CurrentPosition();

        // 2、判断：当前buffer里面是否至少有varint_len + header_size这么多字节
        if (readable < varint_len + static_cast<int>(header_size)) break;

        // 3、取出header对应的那段字节，这里是拷贝
        std::string rpc_header_str(
            buffer->peek() + varint_len, // 起始地址
            header_size                  // 长度
        );

        Krpc::RpcHeader krpcHeader;
        if (!krpcHeader.ParseFromString(rpc_header_str)) {
            KrpcLogger::ERROR("[KrpcProvider][OnMessage] krpcHeader parsef error");
            // 说明这段数据已经坏了，只能丢掉这一段数据
            // 把刚才这段“坏掉的头部”的字节从 buffer 中移除掉
            buffer->retrieve(varint_len + header_size);
            continue;
        }

        // 从header里面拿出service_name/method_name/args_size
        std::string service_name = krpcHeader.service_name();
        std::string method_name = krpcHeader.method_name();
        uint32_t args_size = krpcHeader.args_size();
        //===============新增======================
        uint32_t request_id = krpcHeader.request_id();

        KrpcLogger::INFO("[KrpcProvider][OnMessage] service=" + service_name +
                 " method=" + method_name +
                 " request_id=" + std::to_string(request_id));

        // 4、判断：当前buffer里面是否有足够的varint_len + header_size字节
        if (readable < varint_len + static_cast<int>(header_size) + static_cast<int>(args_size)) {
            break;
        }

        // 5、取出参数部分（args）
        std::string args_str(
            buffer->peek() + varint_len + header_size,
            args_size
        );

        // 6. 现在已经完整解析了一条RPC消息，可以从buffer里面“消费掉”这部分数据
        buffer->retrieve(varint_len + header_size + args_size);

        // 7.接下来就是OnMessage做的事：找到service + method， 
        // 构造reques/response，调用CallMethod

        auto it = service_map.find(service_name);
        if (it == service_map.end()) {
            KrpcLogger::ERROR("[KrpcProvider][OnMessage]" + service_name + "is not exist");
            continue;
        }

        auto mit = it->second.method_map.find(method_name);
        if (mit == it->second.method_map.end()) {
            KrpcLogger::ERROR("[KrpcProvider][OnMessage]" + service_name + "."
                + method_name + "is not exist");
            continue;
        }

        google::protobuf::Service* service = it->second.service;
        const google::protobuf::MethodDescriptor* method = mit->second;

        google::protobuf::Message* request = service->GetRequestPrototype(method).New();
        if (!request->ParseFromString(args_str)) {
            KrpcLogger::ERROR("[KrpcProvider][OnMessage]" + service_name + "." + method_name + "parse error!");
            delete request;
            continue;
        }

        google::protobuf::Message* response = service->GetResponsePrototype(method).New();
        
        // 业务放进线程池
        business_pool_.Enqueue([this, service, method, request, response, conn, request_id] () {
            // 为本次RPC调用创建一个专用的done
            google::protobuf::Closure* done = new RpcDone(this, conn, response, request_id);
            
            // 调用真正的业务方法（如 UserService::Login）
            service->CallMethod(method, nullptr, request, response, done);
        
            delete request;
        });
    }
}

void KrpcProvider::SendRpcResponseInLoop(const muduo::net::TcpConnectionPtr& conn,
                                            google::protobuf::Message* response,
                                            uint32_t request_id) {
    // 保证在IO线程中执行真正的SendRocResponse
    conn->getLoop()->runInLoop([this, conn, response, request_id] () {
        this->SendRpcResponse(conn, response, request_id);//  SendRpcResponse 里面回delete response
    });
}

// 发送RPC响应给客户端
void KrpcProvider::SendRpcResponse(const muduo::net::TcpConnectionPtr &conn, 
                                    google::protobuf::Message *response, 
                                    uint32_t request_id) {
    // 1.先把response序列化成字节
    std::string response_str;
    if (!response->SerializeToString(&response_str)) {
        KrpcLogger::ERROR("[KrpcProvider][SendRpcResponse] serialize error");
        delete response;
        return;
    }

    // 2. 计算响应体长度， 并转成网络字节序（大端）
    uint32_t body_len = static_cast<uint32_t>(response_str.size());
    uint32_t body_len_net = htonl(body_len);
    uint32_t req_id_net = htonl(request_id);

    // 3.组装发送到缓冲区：[4B req_id][4字节长度][body_len字节的protobuf数据]
    std::string send_buf;
    send_buf.resize(8 + body_len);

    // 拷贝request_id
    std::memcpy(&send_buf[0], &req_id_net, sizeof(req_id_net));
    // 拷贝长度头
    std::memcpy(&send_buf[4], &body_len_net, sizeof(body_len_net));
    // 拷贝真正的响应数据
    std::memcpy(&send_buf[8], response_str.data(), body_len);

    // 4. 通过moduo发送
    conn->send(send_buf);

    delete response;
}

// 析构函数，退出事件循环
KrpcProvider::~KrpcProvider() {
    std::cout << "~KrpcProvider()" << std::endl;
    event_loop.quit();  // 退出事件循环
}