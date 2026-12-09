#include <muduo/net/TcpServer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/Buffer.h>
#include <cctype>
#include <iostream>
#include <string>
#include <functional>

class TranslateServer
{
private:
    muduo::net::EventLoop _baseloop;
    muduo::net::TcpServer _server;

public:
    TranslateServer(int port) : _server(&_baseloop,
                                        muduo::net::InetAddress("0.0.0.0", port),
                                        "TranslateServer", muduo::net::TcpServer::kReusePort)
    {
        _server.setConnectionCallback(std::bind(&TranslateServer::ConnectionCB, this, std::placeholders::_1));
        _server.setMessageCallback(std::bind(&TranslateServer::MessageCB, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
    }

    void Start(void)
    {
        _server.start();
        _baseloop.loop();
    }

private:
    // 新连接建立成功时的回调函数
    // 成功以及关闭时都会被调用
    void ConnectionCB(const muduo::net::TcpConnectionPtr &conn)
    {
        if (conn->connected() == true)
        {
            std::cout << "Connect Success" << std::endl;
        }
        else
        {
            std::cout << "Connect close" << std::endl;
            return ;
        }
    }

    std::string process(const std::string & str)
    {
        std::string ret;
        for (auto & x : str)
            ret.push_back(static_cast<char>(std::toupper(static_cast<unsigned char>(x))));
        return ret;
    }
    void MessageCB(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *buf, muduo::Timestamp)
    {
        std::string ret{process(buf->retrieveAllAsString())};
        conn->send(ret);
        return ;
    }
};

int main()
{
    TranslateServer server(9088);
    server.Start();
    return 0;
}
