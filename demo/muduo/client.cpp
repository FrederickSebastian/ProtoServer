#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpClient.h>
#include <muduo/net/EventLoopThread.h>
#include <muduo/base/CountDownLatch.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/Buffer.h>
#include <iostream>
#include <string>
#include <functional>

using std::cout;
using std::endl;

class ClientServer
{
private:
    // 两个线程的分工：
    // 线程 1：程序启动时就存在的主线程，执行 main()，等待键盘输入。
    // 线程 2：startLoop() 创建的后台 I/O 线程，运行 EventLoop，执行网络回调。
    muduo::CountDownLatch _connect_latch;  // 主线程 wait，I/O 线程连接成功后 countDown
    // 构造 EventLoopThread 对象本身还没有启动线程。
    muduo::net::EventLoopThread _loop_thread;
    // 指向后台线程中的 EventLoop；这个指针不是另一个线程。
    muduo::net::EventLoop * _baseloop;
    muduo::net::TcpClient _client;

public:
    ClientServer(const std::string & ip, int port) : 
        _connect_latch(1), 
        // 【第二个线程的启动位置】这行由主线程执行：
        // startLoop() 启动后台线程，后台线程创建 EventLoop 并运行 loop()。
        // 等 EventLoop 就绪后，startLoop() 把它的指针返回给主线程。
        // 成员按声明顺序初始化，因此此时 _loop_thread 已经构造完成。
        _baseloop(_loop_thread.startLoop()),
        // 把 TcpClient 绑定到后台线程的 EventLoop；构造 TcpClient 不会再创建线程。
        _client(_baseloop, muduo::net::InetAddress(ip, port), "ClientServer")
    {
        // 主线程在这里注册回调，此时尚未调用 connect()。
        // std::bind 只是绑定对象和函数，不会启动线程，也不会立即调用回调。
        _client.setConnectionCallback(std::bind(&ClientServer::ConnectionCB, this, std::placeholders::_1));
        _client.setMessageCallback(std::bind(&ClientServer::MessageCB, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
    }

    void ConnectionCB(const muduo::net::TcpConnectionPtr &conn)
    {
        // 【后台 I/O 线程】EventLoop 在连接建立或断开时调用这里。
        if (conn->connected())
        {
            _connect_latch.countDown();  // 唤醒 Connect() 中等待的主线程
        }
    }

    void MessageCB(const muduo::net::TcpConnectionPtr &, muduo::net::Buffer *buf, muduo::Timestamp)
    {
        // 【后台 I/O 线程】收到数据时执行；主线程此时可以仍阻塞在 getline()。
        std::string msg = buf->retrieveAllAsString();
        std::cout << msg << endl;
    }

    void Connect(void)
    {
        // 【主线程】提交连接请求，实际网络事件由后台 EventLoop 处理。
        _client.connect();
        _connect_latch.wait();  // 只阻塞主线程，不阻塞后台线程；连接成功后继续
    }
    void Shutdown(void)
    {
        // 【主线程】提交断开请求，由后台 EventLoop 处理。
        _client.disconnect();
    }
    void consend(const std::string & msg)
    {
        // 【主线程】connection() 加锁取得连接指针。
        // send() 支持跨线程调用，会把这里的发送操作交给所属的后台 EventLoop。
        auto conn = _client.connection();
        if (conn && conn->connected())
            conn->send(msg);
    }
};

int main(void)
{
    // 【第一个线程：主线程】程序进入 main() 时就已经存在，无需显式创建。
    // 构造 server 的过程中，startLoop() 会启动第二个线程。
    ClientServer server("127.0.0.1", 9088);
    server.Connect();
    
    while (true)
    {
        std::string msg;
        cout << "Input: ";
        cout.flush();
        // 【主线程】阻塞等待键盘输入；后台 I/O 线程仍继续处理连接和收包。
        if (!std::getline(std::cin, msg))
            break;
        server.consend(msg);
    }
    server.Shutdown();
    // 离开 main() 时 server 析构，EventLoopThread 的析构负责停止并回收后台线程。
    return 0;
}
