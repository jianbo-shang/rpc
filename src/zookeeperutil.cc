#include <condition_variable>
#include <mutex>

#include "zookeeperutil.h"
#include "Krpcapplication.h"
#include "KrpcLogger.h"

std::mutex cv_mutex;        // 全局锁，用于保护共享变量的线程安全
std::condition_variable cv; // 条件变量，用于线程间通信
bool is_connected = false;  // 标记ZooKeeper客户端是否连接成功

// 全局的watcher观察器，用于接收ZooKeeper服务器的通知
void global_watcher(zhandle_t *zh, int type, int status, const char *path, void *watcherCtx) {
    if (type == ZOO_SESSION_EVENT) {  // 回调消息类型和会话相关的事件
        if (status == ZOO_CONNECTED_STATE) {  // ZooKeeper客户端和服务器连接成功
            std::lock_guard<std::mutex> lock(cv_mutex);  // 加锁保护
            is_connected = true;  // 标记连接成功
        }
    }
    cv.notify_all();  // 通知所有等待的线程
}

// 构造函数，初始化ZooKeeper客户端句柄为空
ZkClient::ZkClient() : m_zhandle(nullptr) {}

// 析构函数，关闭ZooKeeper连接
ZkClient::~ZkClient() {
    if (m_zhandle != nullptr) {
        zookeeper_close(m_zhandle);  // 关闭ZooKeeper连接
    }
}

// 启动ZooKeeper客户端，连接ZooKeeper服务器
void ZkClient::Start() {
    // 从配置文件中读取ZooKeeper服务器的IP和端口
    std::string host = KrpcApplication::GetInstance().GetConfig().Load("zookeeperip");
    std::string port = KrpcApplication::GetInstance().GetConfig().Load("zookeeperport");
    std::string connstr = host + ":" + port;  // 拼接连接字符串

    /*
    zookeeper_mt：多线程版本
    ZooKeeper的API客户端程序提供了三个线程：
    1. API调用线程
    2. 网络I/O线程（使用pthread_create和poll）
    3. watcher回调线程（使用pthread_create）
    */

    // 只设置一次（避免多线程/多次 Start 重复设置）
    static std::once_flag zk_log_flag;
    std::call_once(zk_log_flag, [](){
        zoo_set_debug_level(ZOO_LOG_LEVEL_ERROR);
    });

    // 使用zookeeper_init初始化一个ZooKeeper客户端对象，异步建立与服务器的连接
    m_zhandle = zookeeper_init(connstr.c_str(), global_watcher, 6000, nullptr, nullptr, 0);
    if (nullptr == m_zhandle) {  // 初始化失败
        KrpcLogger::ERROR("[ZkClient][Start] zookeeper_init error");
        exit(EXIT_FAILURE);  // 退出程序
    }

    // 等待连接成功
    std::unique_lock<std::mutex> lock(cv_mutex);
    cv.wait(lock, [] { return is_connected; });  // 阻塞等待，直到连接成功
    KrpcLogger::INFO("[ZkClient][Start] zookeeper_init success");  // 记录日志，表示连接成功
}

// 创建ZooKeeper节点
void ZkClient::Create(const char *path, const char *data, int datalen, int state) {
    char path_buffer[128];  // 用于存储创建的节点路径
    int bufferlen = sizeof(path_buffer);

    // 检查节点是否已经存在
    int flag = zoo_exists(m_zhandle, path, 0, nullptr);
    if (flag == ZNONODE) {  // 如果节点不存在
        // 创建指定的ZooKeeper节点
        flag = zoo_create(m_zhandle, path, data, datalen, 
            &ZOO_OPEN_ACL_UNSAFE, state, path_buffer, bufferlen);
        if (flag == ZOK) {  // 创建成功
            KrpcLogger::INFO("[ZkClient][Create] znode create success... path:" + std::string(path_buffer));
        } else if (flag == ZNODEEXISTS) {
            KrpcLogger::INFO("[ZkClient][Create] znode already exists... path:" + std::string(path_buffer));
        } else {  // 创建失败
            KrpcLogger::ERROR("[ZkClient][Create] znode create failed... path: err = " +  
                        std::to_string(flag));
            exit(EXIT_FAILURE);  // 退出程序
        }
    }
}

// 获取ZooKeeper节点的数据
std::string ZkClient::GetData(const char *path) {
    char buf[64];  // 用于存储节点数据
    int bufferlen = sizeof(buf);

    // 获取指定节点的数据
    int flag = zoo_get(m_zhandle, path, 0, buf, &bufferlen, nullptr);
    if (flag != ZOK) {  // 获取失败
        KrpcLogger::ERROR("[ZkClient][GetData] zoo_get error");
        return "";  // 返回空字符串
    } else {  // 获取成功
        return buf;  // 返回节点数据
    }
    return "";  // 默认返回空字符串
}


// 定义一个函数：输入一个 ZK 路径（比如 "/UserService/Login"）
// 输出它下面的所有子节点名字列表（比如 ["127.0.0.1:8000",
std::vector<std::string> ZkClient::GetChildren(const char* path) {
    std::vector<std::string> res;
    // ZooKeeper C API 使用的结构体，内部有：
    // children.count：子节点数量
    // children.data[i]：每个子节点名字（char*）
    struct String_vector children;

    // 调用ZK的API，取path的所有子节点，存入children中 0：表示不设置 watcher
    int flag = zoo_get_children(m_zhandle, path, 0, &children);
    if (flag != ZOK) {
        KrpcLogger::ERROR("[ZkClient][GetChildren] zoo_get_children error");
        return res;
    }

    res.reserve(children.count);
    for (int i = 0; i < children.count; i++) {
        // 这里只拿到子节点名字，不含父路径
        res.emplace_back(children.data[i]);
    }
    // 非常重要：释放 ZK API 分配的内存。
    deallocate_String_vector(&children);
    return  res;
}