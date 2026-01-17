#ifndef _Krpcprovider_H__
#define _Krpcprovider_H__

#include <muduo/net/TcpServer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include <google/protobuf/descriptor.h>
#include <functional>
#include <string>
#include <unordered_map>
#include <google/protobuf/service.h>
#include <arpa/inet.h>
#include <cstring>

#include "KrpcThreadPool.h"
#include "zookeeperutil.h"

class KrpcProvider
{
public:
    KrpcProvider() = default;
    ~KrpcProvider();

    //这里是提供给外部使用的，可以发布rpc方法的函数接口。
    void NotifyService(google::protobuf::Service* service);
    //启动rpc服务节点，开始提供rpc远程网络调用服务
    void Run();

    void OnConnection(const muduo::net::TcpConnectionPtr& conn);
    void OnMessage(const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buffer, muduo::Timestamp receive_time);
    void SendRpcResponse(const muduo::net::TcpConnectionPtr& conn, 
                            google::protobuf::Message* response,
                            uint32_t request_id);

    // ✅ 新增：在 IO 线程中发送响应的辅助函数
    void SendRpcResponseInLoop(const muduo::net::TcpConnectionPtr& conn,
                               google::protobuf::Message* response,
                               uint32_t request_id);

private:
    struct ServiceInfo
    {
        google::protobuf::Service* service;
        std::unordered_map<std::string, const google::protobuf::MethodDescriptor*> method_map;
    };
    std::unordered_map<std::string, ServiceInfo>service_map;//保存服务对象和rpc方法
    muduo::net::EventLoop event_loop;
    
    // 新增
    KrpcThreadPool business_pool_{4};
};
#endif 







